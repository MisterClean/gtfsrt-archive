//! Resolve a certified UTC day against the local, append-only feed catalog.
//! Never infer activation from the first observed attempt. It could be missing.
use super::*;
use crate::config::FeedAddition;

// An all-profile addition can be absent from the canary scheduler entirely.
fn additions(config: &Config) -> impl Iterator<Item = &FeedAddition> {
    config.feed_additions.iter().filter(|change| {
        config
            .active_feeds()
            .any(|(_, feed)| change.feeds.contains(&feed.id))
    })
}

pub(super) fn origins(journal: &Journal, config: &Config, end: i64) -> Result<Vec<i64>> {
    let mut times = Vec::new();
    for change in additions(config) {
        let mut origin = None;
        for (agency, feed) in config.active_feeds() {
            if !change.feeds.contains(&feed.id) {
                continue;
            }
            let time = journal
                .get_state(&format!("collector.origin.{}", feed.id))?
                .with_context(|| format!("missing schedule origin for {}/{}", agency.id, feed.id))?
                .parse::<i64>()?;
            ensure!(
                origin.replace(time).is_none_or(|other| time == other),
                "inconsistent schedule origins for feeds added after {}",
                change.previous_version
            );
        }
        let time = origin.context("no active feed to establish configuration change")?;
        ensure!(
            time > 0 && times.last().is_none_or(|&last| time > last),
            "schedule origins must increase in catalog order"
        );
        times.push(time);
    }
    times.retain(|&t| t < end);
    Ok(times)
}

/// Undo only declared additions after this date. All other catalog fields
/// still participate in the original signature, including URLs and intervals.
pub(super) fn resolve(config: &Config, times: &[i64], end: i64) -> Result<Config> {
    let mut historical = config.clone();
    historical.feed_additions = additions(config).cloned().collect();
    ensure!(
        times.len() <= historical.feed_additions.len()
            && times.iter().all(|&t| t > 0 && t < end)
            && times.windows(2).all(|pair| pair[0] < pair[1]),
        "invalid certified feed activation history"
    );
    for change in historical.feed_additions.drain(times.len()..).rev() {
        historical.version = change.previous_version;
        historical.agencies.retain_mut(|agency| {
            let was_static_only = agency.feeds.is_empty();
            agency.feeds.retain(|feed| !change.feeds.contains(&feed.id));
            was_static_only || !agency.feeds.is_empty()
        });
    }
    for (change, &time) in historical.feed_additions.iter_mut().zip(times) {
        change.activated_at_ms = Some(time);
    }
    Ok(historical)
}

pub(super) fn signature(config: &Config) -> Result<String> {
    let feeds: Vec<_> = config.active_feeds().map(|(a, f)| (&a.id, &f.id)).collect();
    let catalog = (
        &config.version,
        feeds,
        publication::config_signature(config, None)?,
    );
    // Preserve pre-transition v2 certificates byte-for-byte.
    let bytes = if config.feed_additions.is_empty() {
        serde_json::to_vec(&catalog)?
    } else {
        serde_json::to_vec(&(catalog, &config.feed_additions))?
    };
    Ok(sha256(&bytes))
}

impl Day {
    pub(super) fn verified_config(&self, config: &Config) -> Result<Config> {
        let (_, end) = crate::reporting::bounds(self.date)?;
        let resolved = resolve(config, &self.activations, end)?;
        ensure!(
            self.config == signature(&resolved)?,
            "configuration changed for {}",
            self.date
        );
        Ok(resolved)
    }
}
