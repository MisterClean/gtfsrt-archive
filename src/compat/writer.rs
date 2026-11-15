use std::fs::{self, File};
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arrow_array::RecordBatch;
use arrow_array::builder::{
    ArrayBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder,
    StringBuilder, TimestampMicrosecondBuilder, UInt32Builder, UInt64Builder,
};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

use crate::archive::{DiskReserve, StageFile};

const MAX_BATCH_ROWS: usize = 4096;
const MAX_BATCH_BYTES: usize = 1024 * 1024;
const MAX_ROW_GROUP_ROWS: usize = 65_536;
const MAX_ROW_GROUP_BYTES: usize = 8 * 1024 * 1024;
// Canonical publication uses one object copy, limited to 5 GB per object.
const MAX_FILE_BYTES: u64 = 5_000_000_000;

struct BoundedFile {
    inner: StageFile,
    bytes: u64,
}

impl Write for BoundedFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.bytes.saturating_add(buf.len() as u64) > MAX_FILE_BYTES {
            return Err(io::Error::new(
                ErrorKind::FileTooLarge,
                "compatibility Parquet exceeds limit for canonical publication",
            ));
        }
        let written = self.inner.write(buf)?;
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[derive(Clone, Copy)]
pub(super) enum Cell<'a> {
    Null,
    Text(&'a str),
    Bool(bool),
    I32(i32),
    I64(i64),
    U32(u32),
    U64(u64),
    F32(f32),
    F64(f64),
}

impl Cell<'_> {
    fn bytes(self) -> usize {
        match self {
            Self::Null | Self::Bool(_) => 1,
            Self::Text(v) => v.len() + 5,
            Self::I32(_) | Self::U32(_) | Self::F32(_) => 5,
            Self::I64(_) | Self::U64(_) | Self::F64(_) => 9,
        }
    }
}

impl<'a> From<&'a str> for Cell<'a> {
    fn from(text: &'a str) -> Self {
        Self::Text(text)
    }
}

macro_rules! columns {
    ($($variant:ident($ty:ty): $builder:ident),+ $(,)?) => {
        $(
            impl<'a> From<Option<$ty>> for Cell<'a> {
                fn from(value: Option<$ty>) -> Self {
                    value.map_or(Self::Null, Self::$variant)
                }
            }
        )+

        enum Column {
            $($variant($builder),)+
            Timestamp(TimestampMicrosecondBuilder),
        }

        impl Column {
            fn builder(&mut self) -> &mut dyn ArrayBuilder {
                match self {
                    $(Self::$variant(builder) => builder,)+
                    Self::Timestamp(builder) => builder,
                }
            }

            fn append(&mut self, value: Cell<'_>) -> Result<()> {
                match (self, value) {
                    $(
                        (Self::$variant(builder), Cell::$variant(v)) => builder.append_value(v),
                        (Self::$variant(builder), Cell::Null) => builder.append_null(),
                    )+
                    (Self::Timestamp(builder), Cell::I64(v)) => builder.append_value(v),
                    (Self::Timestamp(builder), Cell::Null) => builder.append_null(),
                    _ => bail!("compatibility row does not match column type"),
                }
                Ok(())
            }
        }
    };
}

columns!(
    Text(&'a str): StringBuilder,
    Bool(bool): BooleanBuilder,
    I32(i32): Int32Builder,
    I64(i64): Int64Builder,
    U32(u32): UInt32Builder,
    U64(u64): UInt64Builder,
    F32(f32): Float32Builder,
    F64(f64): Float64Builder,
);

impl Column {
    fn new(ty: &DataType) -> Result<Self> {
        Ok(match ty {
            DataType::Utf8 => Self::Text(StringBuilder::new()),
            DataType::Boolean => Self::Bool(BooleanBuilder::new()),
            DataType::Int32 => Self::I32(Int32Builder::new()),
            DataType::Int64 => Self::I64(Int64Builder::new()),
            DataType::UInt32 => Self::U32(UInt32Builder::new()),
            DataType::UInt64 => Self::U64(UInt64Builder::new()),
            DataType::Float32 => Self::F32(Float32Builder::new()),
            DataType::Float64 => Self::F64(Float64Builder::new()),
            DataType::Timestamp(TimeUnit::Microsecond, Some(tz)) => {
                Self::Timestamp(TimestampMicrosecondBuilder::new().with_timezone(tz.clone()))
            }
            _ => bail!("unsupported compatibility column type {ty}"),
        })
    }
}

pub(super) struct Writer {
    path: PathBuf,
    schema: SchemaRef,
    columns: Vec<Column>,
    reserve: Option<Arc<DiskReserve>>,
    writer: Option<ArrowWriter<BoundedFile>>,
    buffered_rows: usize,
    buffered_bytes: usize,
    rows: u64,
}

impl Writer {
    pub(super) fn new(
        path: &Path,
        schema: SchemaRef,
        reserve: Option<&Arc<DiskReserve>>,
    ) -> Result<Self> {
        let columns = schema
            .fields()
            .iter()
            .map(|field| Column::new(field.data_type()))
            .collect::<Result<_>>()?;
        Ok(Self {
            path: path.to_owned(),
            schema,
            columns,
            reserve: reserve.cloned(),
            writer: None,
            buffered_rows: 0,
            buffered_bytes: 0,
            rows: 0,
        })
    }

    pub(super) fn push<'a>(
        &mut self,
        row: impl IntoIterator<Item = Cell<'a>, IntoIter: Clone>,
    ) -> Result<()> {
        let row = row.into_iter();
        let size = row.clone().map(Cell::bytes).sum::<usize>();
        if self.buffered_rows > 0 && self.buffered_bytes + size > MAX_BATCH_BYTES {
            self.flush()?;
        }
        let mut row = row;
        for column in &mut self.columns {
            column.append(row.next().context("short compatibility row")?)?;
        }
        ensure!(row.next().is_none(), "long compatibility row");
        self.buffered_bytes += size;
        self.buffered_rows += 1;
        self.rows += 1;
        if self.buffered_rows >= MAX_BATCH_ROWS || self.buffered_bytes >= MAX_BATCH_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.buffered_rows == 0 {
            return Ok(());
        }
        let columns = self
            .columns
            .iter_mut()
            .map(|column| column.builder().finish())
            .collect();
        let batch = RecordBatch::try_new(self.schema.clone(), columns)?;
        if self.writer.is_none() {
            if let Some(parent) = self.path.parent().filter(|p| !p.as_os_str().is_empty()) {
                fs::create_dir_all(parent)?;
            }
            let file = BoundedFile {
                inner: StageFile::create(&self.path, self.reserve.as_ref())?,
                bytes: 0,
            };
            let properties = WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(9)?))
                .set_dictionary_enabled(true)
                .set_max_row_group_row_count(Some(MAX_ROW_GROUP_ROWS))
                .set_max_row_group_bytes(Some(MAX_ROW_GROUP_BYTES))
                .build();
            self.writer = Some(ArrowWriter::try_new(
                file,
                self.schema.clone(),
                Some(properties),
            )?);
        }
        let writer = self.writer.as_mut().context("open compatibility writer")?;
        writer.write(&batch)?;
        if writer.memory_size() >= MAX_ROW_GROUP_BYTES {
            writer.flush()?;
        }
        self.buffered_rows = 0;
        self.buffered_bytes = 0;
        Ok(())
    }

    pub(super) fn close(mut self) -> Result<u64> {
        self.flush()?;
        if let Some(writer) = self.writer {
            writer.close()?;
            File::open(&self.path)?.sync_all()?;
        }
        Ok(self.rows)
    }
}
