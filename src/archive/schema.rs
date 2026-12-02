use std::{
    collections::BTreeMap,
    fs::File,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result, bail, ensure};
use arrow_array::{
    RecordBatch,
    builder::{
        ArrayBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder,
        LargeBinaryBuilder, StringBuilder, UInt16Builder, UInt32Builder, UInt64Builder,
    },
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::{Compression, Encoding, ZstdLevel},
    file::properties::{WriterProperties, WriterPropertiesBuilder},
    schema::types::ColumnPath,
};

use super::{DiskReserve, StageFile};

const BATCH_ROWS: usize = 4_096;
const BATCH_BYTES: usize = 4 * 1024 * 1024;
const SHARD_BYTES: usize = 128 * 1024 * 1024;

pub(super) fn shard_path(base: &Path, part: usize) -> PathBuf {
    let mut name = base.as_os_str().to_owned();
    name.push(format!("-{part:04}.parquet"));
    PathBuf::from(name)
}

macro_rules! tables {
    ($($kind:ident => $name:literal { $($column:ident: $ty:ident $nullable:literal),+ $(,)? }),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
        pub(super) enum Table { $($kind),+ }

        impl Table {
            pub(super) const ALL: &[Self] = &[$(Self::$kind),+];

            pub(super) fn name(self) -> &'static str {
                match self { $(Self::$kind => $name),+ }
            }

            pub(super) fn schema(self) -> SchemaRef {
                let fields = match self {
                    $(Self::$kind => vec![$(Field::new(stringify!($column), DataType::$ty, $nullable)),+]),+
                };
                Arc::new(Schema::new(fields))
            }
        }
    };
}

tables! {
    Captures => "captures" {
        sequence: Int64 false,
        batch_id: Int64 false,
        attempt_id: Utf8 false,
        agency_id: Utf8 false,
        feed_id: Utf8 false,
        config_version: Utf8 false,
        scheduled_at: Int64 false,
        started_at: Int64 true,
        completed_at: Int64 false,
        outcome: Utf8 false,
        http_status: UInt16 true,
        error_category: Utf8 true,
        validation_status: Utf8 false,
        feed_timestamp: UInt64 true,
        gtfs_rt_version: Utf8 true,
        incrementality: Int32 true,
        feed_version: Utf8 true,
        etag: Utf8 true,
        last_modified: Utf8 true,
        content_type: Utf8 true,
        content_encoding: Utf8 true,
        payload_length: UInt64 true,
        payload_sha256: Utf8 true,
        entity_count: UInt64 true,
        collector_version: Utf8 false,
        schema_version: UInt32 false,
        body_id: Int64 true
    },
    Bodies => "snapshot_bodies" {
        body_id: Int64 false,
        payload: LargeBinary false
    },
    Membership => "snapshot_entities" {
        capture_sequence: Int64 false,
        ordinal: UInt32 false,
        state_id: UInt64 false,
        entity_id: Utf8 false
    },
    States => "entity_states" {
        state_id: UInt64 false,
        first_capture_sequence: Int64 false,
        entity_id: Utf8 false,
        is_deleted: Boolean true,
        entity_proto: LargeBinary false
    },
    Vehicles => "vehicle_positions" {
        state_id: UInt64 false,
        scheduled_at: Int64 false,
        entity_id: Utf8 false,
        vehicle_id: Utf8 true,
        vehicle_label: Utf8 true,
        license_plate: Utf8 true,
        wheelchair_accessible: Int32 true,
        trip_id: Utf8 true,
        route_id: Utf8 true,
        direction_id: UInt32 true,
        start_date: Utf8 true,
        start_time: Utf8 true,
        trip_schedule_relationship: Int32 true,
        timestamp: UInt64 true,
        latitude: Float32 true,
        longitude: Float32 true,
        bearing: Float32 true,
        odometer: Float64 true,
        speed: Float32 true,
        current_stop_sequence: UInt32 true,
        stop_id: Utf8 true,
        current_status: Int32 true,
        congestion_level: Int32 true,
        occupancy_status: Int32 true,
        occupancy_percentage: UInt32 true
    },
    Carriages => "vehicle_carriages" {
        state_id: UInt64 false,
        ordinal: UInt32 false,
        id: Utf8 true,
        label: Utf8 true,
        occupancy_status: Int32 true,
        occupancy_percentage: Int32 true,
        carriage_sequence: UInt32 true
    },
    Trips => "trip_updates" {
        state_id: UInt64 false,
        scheduled_at: Int64 false,
        entity_id: Utf8 false,
        vehicle_id: Utf8 true,
        vehicle_label: Utf8 true,
        license_plate: Utf8 true,
        wheelchair_accessible: Int32 true,
        trip_id: Utf8 true,
        route_id: Utf8 true,
        direction_id: UInt32 true,
        start_date: Utf8 true,
        start_time: Utf8 true,
        trip_schedule_relationship: Int32 true,
        timestamp: UInt64 true,
        delay: Int32 true,
        new_trip_id: Utf8 true,
        new_start_date: Utf8 true,
        new_start_time: Utf8 true,
        shape_id: Utf8 true,
        trip_headsign: Utf8 true,
        trip_short_name: Utf8 true,
        stop_time_count: UInt32 false,
        stop_times_framed_proto: LargeBinary true
    },
    Stops => "stop_time_updates" {
        state_id: UInt64 false,
        ordinal: UInt32 false,
        scheduled_at: Int64 false,
        trip_id: Utf8 true,
        start_date: Utf8 true,
        start_time: Utf8 true,
        stop_sequence: UInt32 true,
        stop_id: Utf8 true,
        schedule_relationship: Int32 true,
        departure_occupancy_status: Int32 true,
        arrival_delay: Int32 true,
        arrival_time: Int64 true,
        arrival_uncertainty: Int32 true,
        arrival_scheduled_time: Int64 true,
        departure_delay: Int32 true,
        departure_time: Int64 true,
        departure_uncertainty: Int32 true,
        departure_scheduled_time: Int64 true
    },
    Alerts => "alerts" {
        state_id: UInt64 false,
        scheduled_at: Int64 false,
        entity_id: Utf8 false,
        cause: Int32 true,
        effect: Int32 true,
        severity_level: Int32 true
    },
    AlertPeriods => "alert_periods" {
        state_id: UInt64 false,
        kind: Utf8 false,
        ordinal: UInt32 false,
        start: UInt64 true,
        end: UInt64 true
    },
    AlertSelectors => "alert_selectors" {
        state_id: UInt64 false,
        ordinal: UInt32 false,
        agency_id: Utf8 true,
        route_id: Utf8 true,
        route_type: Int32 true,
        direction_id: UInt32 true,
        stop_id: Utf8 true,
        trip_id: Utf8 true,
        trip_route_id: Utf8 true,
        trip_direction_id: UInt32 true,
        trip_start_date: Utf8 true,
        trip_start_time: Utf8 true,
        trip_schedule_relationship: Int32 true
    },
    AlertTranslations => "alert_translations" {
        state_id: UInt64 false,
        kind: Utf8 false,
        ordinal: UInt32 false,
        language: Utf8 true,
        text: Utf8 false
    },
    AlertImages => "alert_images" {
        state_id: UInt64 false,
        ordinal: UInt32 false,
        language: Utf8 true,
        url: Utf8 false,
        media_type: Utf8 false
    },
}

pub(super) enum Cell<'a> {
    Boolean(Option<bool>),
    UInt16(Option<u16>),
    UInt32(Option<u32>),
    UInt64(Option<u64>),
    Int32(Option<i32>),
    Int64(Option<i64>),
    Float32(Option<f32>),
    Float64(Option<f64>),
    Utf8(Option<&'a str>),
    LargeBinary(Option<&'a [u8]>),
}

macro_rules! cell_conversions {
    ($($variant:ident: $ty:ty),+ $(,)?) => {$(
        impl<'a> From<$ty> for Cell<'a> {
            fn from(value: $ty) -> Self {
                Self::$variant(Some(value))
            }
        }
        impl<'a> From<Option<$ty>> for Cell<'a> {
            fn from(value: Option<$ty>) -> Self {
                Self::$variant(value)
            }
        }
    )+};
}
cell_conversions! {
    Boolean: bool, UInt16: u16, UInt32: u32, UInt64: u64, Int32: i32, Int64: i64,
    Float32: f32, Float64: f64, Utf8: &'a str, LargeBinary: &'a [u8],
}

macro_rules! columns {
    ($($variant:ident: $builder:ident),+ $(,)?) => {
        enum Column { $($variant($builder)),+ }

        impl Column {
            fn new(data_type: &DataType) -> Result<Self> {
                match data_type {
                    $(DataType::$variant => Ok(Self::$variant($builder::new())),)+
                    other => bail!("unsupported archive column type {other}"),
                }
            }

            fn append(&mut self, value: Cell<'_>) -> Result<()> {
                match (self, value) {
                    $((Self::$variant(column), Cell::$variant(value)) => column.append_option(value),)+
                    _ => bail!("value does not match archive column type"),
                }
                Ok(())
            }

            fn builder(&mut self) -> &mut dyn ArrayBuilder {
                match self { $(Self::$variant(builder) => builder),+ }
            }
        }
    };
}
columns! {
    Boolean: BooleanBuilder, UInt16: UInt16Builder, UInt32: UInt32Builder,
    UInt64: UInt64Builder, Int32: Int32Builder, Int64: Int64Builder,
    Float32: Float32Builder, Float64: Float64Builder, Utf8: StringBuilder,
    LargeBinary: LargeBinaryBuilder,
}

impl Cell<'_> {
    fn estimated_bytes(&self) -> usize {
        match self {
            Self::LargeBinary(Some(value)) => 8 + value.len(),
            Self::Utf8(Some(value)) => 4 + value.len(),
            _ => 8,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum ColumnEncoding {
    Dictionary,
    Plain,
    Delta,
}

impl ColumnEncoding {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Dictionary => "dictionary",
            Self::Plain => "plain",
            Self::Delta => "delta_selected",
        }
    }

    fn apply(self, builder: WriterPropertiesBuilder, schema: &Schema) -> WriterPropertiesBuilder {
        match self {
            Self::Dictionary => builder,
            Self::Plain => builder.set_dictionary_enabled(false),
            Self::Delta => {
                let mut builder = builder.set_dictionary_enabled(false);
                for field in schema.fields() {
                    let name = field.name().as_str();
                    let encoding = match field.data_type() {
                        DataType::Int64 | DataType::UInt64
                            if name == "sequence"
                                || name == "body_id"
                                || name == "state_id"
                                || name == "scheduled_at"
                                || name == "timestamp" =>
                        {
                            Encoding::DELTA_BINARY_PACKED
                        }
                        DataType::Utf8
                            if matches!(
                                name,
                                "entity_id" | "vehicle_id" | "trip_id" | "route_id"
                            ) =>
                        {
                            Encoding::DELTA_BYTE_ARRAY
                        }
                        _ => continue,
                    };
                    builder = builder.set_column_encoding(ColumnPath::from(name), encoding);
                }
                builder
            }
        }
    }
}

pub(super) struct Shard {
    pub(super) table: Table,
    pub(super) path: PathBuf,
    pub(super) rows: u64,
}

struct TableWriter {
    base: PathBuf,
    table: Table,
    schema: SchemaRef,
    props: WriterProperties,
    reserve: Option<Arc<DiskReserve>>,
    writer: Option<ArrowWriter<StageFile>>,
    shards: Vec<Shard>,
    columns: Vec<Column>,
    rows: u64,
    buffered_rows: usize,
    buffered_bytes: usize,
}

impl TableWriter {
    fn open(
        path: &Path,
        table: Table,
        level: i32,
        encoding: ColumnEncoding,
        reserve: Option<&Arc<DiskReserve>>,
    ) -> Result<Self> {
        let schema = table.schema();
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(level)?));
        let props = encoding.apply(properties, &schema).build();
        let columns = schema
            .fields()
            .iter()
            .map(|field| Column::new(field.data_type()))
            .collect::<Result<_>>()?;
        Ok(Self {
            base: path.to_owned(),
            table,
            schema,
            props,
            reserve: reserve.cloned(),
            writer: None,
            shards: Vec::new(),
            columns,
            rows: 0,
            buffered_rows: 0,
            buffered_bytes: 0,
        })
    }

    fn push<'a>(&mut self, row: impl IntoIterator<Item = Cell<'a>>) -> Result<()> {
        let mut row = row.into_iter();
        for column in &mut self.columns {
            let value = row.next().context("short archive row")?;
            self.buffered_bytes += value.estimated_bytes();
            column.append(value)?;
        }
        ensure!(row.next().is_none(), "long archive row");
        self.buffered_rows += 1;
        self.rows += 1;
        if self.buffered_rows >= BATCH_ROWS || self.buffered_bytes >= BATCH_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn open_shard(&self) -> Result<ArrowWriter<StageFile>> {
        let path = shard_path(&self.base, self.shards.len());
        let file = StageFile::create(&path, self.reserve.as_ref())?;
        Ok(ArrowWriter::try_new(
            file,
            Arc::clone(&self.schema),
            Some(self.props.clone()),
        )?)
    }

    fn close_shard(&mut self) -> Result<()> {
        let Some(writer) = self.writer.take() else {
            return Ok(());
        };
        writer.close()?;
        let path = shard_path(&self.base, self.shards.len());
        File::open(&path)?.sync_all()?;
        self.shards.push(Shard {
            table: self.table,
            path,
            rows: self.rows,
        });
        self.rows = 0;
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.buffered_rows > 0 {
            let columns = self
                .columns
                .iter_mut()
                .map(|column| column.builder().finish())
                .collect();
            let batch = RecordBatch::try_new(Arc::clone(&self.schema), columns)?;
            if self.writer.is_none() {
                self.writer = Some(self.open_shard()?);
            }
            let writer = self.writer.as_mut().context("open Parquet shard")?;
            writer.write(&batch)?;
            writer.flush()?;
            if writer.bytes_written() >= SHARD_BYTES {
                self.close_shard()?;
            }
            self.buffered_rows = 0;
            self.buffered_bytes = 0;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Vec<Shard>> {
        self.flush()?;
        if self.shards.is_empty() && self.writer.is_none() {
            self.writer = Some(self.open_shard()?);
        }
        self.close_shard()?;
        Ok(self.shards)
    }
}

pub(super) struct Tables(BTreeMap<Table, TableWriter>);

impl Tables {
    pub(super) fn open(
        paths: &BTreeMap<Table, PathBuf>,
        level: i32,
        encoding: ColumnEncoding,
        reserve: Option<&Arc<DiskReserve>>,
    ) -> Result<Self> {
        let mut writers = BTreeMap::new();
        for (&table, path) in paths {
            if let Some(reserve) = reserve {
                reserve.check(reserve.allocation_block.saturating_mul(6))?;
            }
            std::fs::create_dir_all(path.parent().context("table path has no parent")?)?;
            writers.insert(
                table,
                TableWriter::open(path, table, level, encoding, reserve)?,
            );
        }
        Ok(Self(writers))
    }

    pub(super) fn push<'a>(
        &mut self,
        table: Table,
        row: impl IntoIterator<Item = Cell<'a>>,
    ) -> Result<()> {
        self.0
            .get_mut(&table)
            .context("archive table is not open")?
            .push(row)
            .with_context(|| format!("write {} row", table.name()))
    }

    pub(super) fn finish(self) -> Result<Vec<Shard>> {
        let mut shards = Vec::new();
        for writer in self.0.into_values() {
            shards.extend(writer.finish()?);
        }
        Ok(shards)
    }
}

pub(super) fn reader(
    path: &Path,
    table: Table,
    expected_rows: u64,
) -> Result<parquet::arrow::arrow_reader::ParquetRecordBatchReader> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let rows = u64::try_from(builder.metadata().file_metadata().num_rows())?;
    ensure!(
        rows == expected_rows,
        "row count mismatch for {}",
        path.display()
    );
    ensure!(
        builder.schema().fields() == table.schema().fields(),
        "schema mismatch for {}",
        path.display()
    );
    let batch_size = match table {
        Table::Bodies => 1,
        Table::States => 256,
        _ => BATCH_ROWS,
    };
    Ok(builder.with_batch_size(batch_size).build()?)
}
