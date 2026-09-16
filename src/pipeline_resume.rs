// Resumable checkpoints for long data/ML prep pipelines.
//
// Function map:
// - PipelineResume::open(): loads or initializes the active checkpoint.
// - PipelineResume::begin_step()/complete_step()/fail_step(): records step state.
// - PipelineResume::invalidate_data_steps_if_bars_stale(): drops completed
//   data steps (and everything downstream) when the DB's bars predate the
//   latest completed market close.
// - PipelineResume::finish(): removes the checkpoint after full success.

use crate::{logging, paths};
use chrono::{NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::PathBuf;
use std::time::UNIX_EPOCH;

const STATE_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PipelineResumeProfile {
    pub name: String,
    pub parameters: BTreeMap<String, String>,
    pub binary_fingerprint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineStep {
    pub id: String,
    pub index: usize,
    pub total: usize,
    pub label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CompletedStep {
    id: String,
    index: usize,
    total: usize,
    label: String,
    completed_at_utc: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FailedStep {
    id: String,
    index: usize,
    total: usize,
    label: String,
    failed_at_utc: String,
    error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PipelineResumeState {
    version: u32,
    profile: PipelineResumeProfile,
    started_at_utc: String,
    updated_at_utc: String,
    completed_steps: BTreeMap<String, CompletedStep>,
    last_failed_step: Option<FailedStep>,
}

pub struct PipelineResume {
    path: PathBuf,
    state: PipelineResumeState,
}

impl PipelineResumeProfile {
    pub fn new(name: impl Into<String>, parameters: BTreeMap<String, String>) -> Self {
        Self {
            name: name.into(),
            parameters,
            binary_fingerprint: current_binary_fingerprint(),
        }
    }
}

impl PipelineStep {
    pub fn new(id: &'static str, index: usize, total: usize, label: &'static str) -> Self {
        Self {
            id: id.to_string(),
            index,
            total,
            label: label.to_string(),
        }
    }
}

impl PipelineResume {
    pub fn open(profile: PipelineResumeProfile, restart: bool) -> anyhow::Result<Self> {
        let path = checkpoint_path();
        if restart && path.exists() {
            let _ = fs::remove_file(&path);
            log_event(serde_json::json!({
                "event": "pipeline_resume_checkpoint_reset",
                "level": "warn",
                "reason": "--restart",
                "checkpoint_file": path.display().to_string(),
            }));
        }

        if let Some(mut state) = read_state(&path)? {
            if state.version == STATE_VERSION && state.profile == profile {
                state.updated_at_utc = utc_now();
                let completed = state.completed_steps.len();
                if completed > 0 {
                    println!(
                        "  Resume: {} completed step(s) loaded from {}",
                        completed,
                        path.display()
                    );
                } else {
                    println!("  Resume: checkpoint active at {}", path.display());
                }
                write_state(&path, &state)?;
                log_event(serde_json::json!({
                    "event": "pipeline_resume_checkpoint_loaded",
                    "level": "info",
                    "profile": state.profile.name,
                    "completed_steps": completed,
                    "checkpoint_file": path.display().to_string(),
                }));
                return Ok(Self { path, state });
            }

            log_event(serde_json::json!({
                "event": "pipeline_resume_checkpoint_reset",
                "level": "warn",
                "reason": "profile_changed",
                "old_profile": state.profile.name,
                "new_profile": profile.name,
                "checkpoint_file": path.display().to_string(),
            }));
            let _ = fs::remove_file(&path);
        }

        let now = utc_now();
        let state = PipelineResumeState {
            version: STATE_VERSION,
            profile,
            started_at_utc: now.clone(),
            updated_at_utc: now,
            completed_steps: BTreeMap::new(),
            last_failed_step: None,
        };
        write_state(&path, &state)?;
        println!("  Resume: checkpoint file {}", path.display());
        log_event(serde_json::json!({
            "event": "pipeline_resume_checkpoint_started",
            "level": "info",
            "profile": state.profile.name,
            "checkpoint_file": path.display().to_string(),
        }));
        Ok(Self { path, state })
    }

    pub fn begin_step(&self, step: &PipelineStep) -> bool {
        if let Some(completed) = self.state.completed_steps.get(&step.id) {
            println!(
                "\n{}/{} {} (resume: already completed at {})",
                step.index, step.total, step.label, completed.completed_at_utc
            );
            log_event(serde_json::json!({
                "event": "pipeline_resume_step_skipped",
                "level": "info",
                "profile": self.state.profile.name,
                "step_id": step.id,
                "step_index": step.index,
                "step_total": step.total,
                "step_label": step.label,
                "completed_at_utc": completed.completed_at_utc,
                "checkpoint_file": self.path.display().to_string(),
            }));
            return false;
        }

        println!("\n{}/{} {}", step.index, step.total, step.label);
        log_event(serde_json::json!({
            "event": "pipeline_resume_step_started",
            "level": "info",
            "profile": self.state.profile.name,
            "step_id": step.id,
            "step_index": step.index,
            "step_total": step.total,
            "step_label": step.label,
            "checkpoint_file": self.path.display().to_string(),
        }));
        true
    }

    pub fn complete_step(&mut self, step: &PipelineStep) -> anyhow::Result<()> {
        let now = utc_now();
        self.state.completed_steps.insert(
            step.id.clone(),
            CompletedStep {
                id: step.id.clone(),
                index: step.index,
                total: step.total,
                label: step.label.clone(),
                completed_at_utc: now.clone(),
            },
        );
        self.state.last_failed_step = None;
        self.state.updated_at_utc = now.clone();
        write_state(&self.path, &self.state)?;
        log_event(serde_json::json!({
            "event": "pipeline_resume_step_completed",
            "level": "info",
            "profile": self.state.profile.name,
            "step_id": step.id,
            "step_index": step.index,
            "step_total": step.total,
            "step_label": step.label,
            "completed_at_utc": now,
            "completed_steps": self.state.completed_steps.len(),
            "checkpoint_file": self.path.display().to_string(),
        }));
        Ok(())
    }

    pub fn fail_step(&mut self, step: &PipelineStep, err: &anyhow::Error) -> anyhow::Result<()> {
        let now = utc_now();
        self.state.last_failed_step = Some(FailedStep {
            id: step.id.clone(),
            index: step.index,
            total: step.total,
            label: step.label.clone(),
            failed_at_utc: now.clone(),
            error: err.to_string(),
        });
        self.state.updated_at_utc = now.clone();
        write_state(&self.path, &self.state)?;
        log_event(serde_json::json!({
            "event": "pipeline_resume_step_failed",
            "level": "error",
            "profile": self.state.profile.name,
            "step_id": step.id,
            "step_index": step.index,
            "step_total": step.total,
            "step_label": step.label,
            "failed_at_utc": now,
            "error": err.to_string(),
            "completed_steps": self.state.completed_steps.len(),
            "checkpoint_file": self.path.display().to_string(),
        }));
        Ok(())
    }

    /// Drops completed data-step markers (and everything downstream of them)
    /// when the checkpoint's bar sync predates the latest completed market
    /// close.
    ///
    /// A resume checkpoint can mark the "bars" step completed while the DB's
    /// bars actually predate the latest market close — e.g. the pipeline ran
    /// before the close, crashed, and resumed after it. Without this check
    /// the resume logic skips the bars step and the pipeline trains on stale
    /// data while reporting success. Callers pass ground-truth dates:
    /// `latest_bar_date` is `MAX(date)` from the bars table and
    /// `latest_market_close` is the latest completed daily-bar date from the
    /// configured market calendar. `data_step_ids` lists the pipeline steps
    /// that derive from market data (e.g. "universe", "sp500", "bars", ...);
    /// every completed step indexed at or after the earliest completed data
    /// step is invalidated, because it was computed from stale data.
    ///
    /// Returns the number of completed steps invalidated (0 when the data
    /// is current or no data step was marked completed).
    pub fn invalidate_data_steps_if_bars_stale(
        &mut self,
        data_step_ids: &[&str],
        latest_bar_date: Option<NaiveDate>,
        latest_market_close: NaiveDate,
    ) -> anyhow::Result<usize> {
        let bars_stale = match latest_bar_date {
            None => true,
            Some(date) => date < latest_market_close,
        };
        if !bars_stale {
            return Ok(0);
        }
        let earliest_data_index = self
            .state
            .completed_steps
            .values()
            .filter(|step| data_step_ids.contains(&step.id.as_str()))
            .map(|step| step.index)
            .min();
        let Some(cutoff) = earliest_data_index else {
            return Ok(0);
        };
        let invalidated: Vec<String> = self
            .state
            .completed_steps
            .values()
            .filter(|step| step.index >= cutoff)
            .map(|step| step.id.clone())
            .collect();
        for id in &invalidated {
            self.state.completed_steps.remove(id);
        }
        if self
            .state
            .last_failed_step
            .as_ref()
            .is_some_and(|failed| failed.index >= cutoff)
        {
            self.state.last_failed_step = None;
        }
        self.state.updated_at_utc = utc_now();
        write_state(&self.path, &self.state)?;
        println!(
            "  Resume: invalidated {} stale completed step(s) — bars through {} predate latest market close {}",
            invalidated.len(),
            latest_bar_date.map_or_else(|| "none".to_string(), |date| date.to_string()),
            latest_market_close,
        );
        log_event(serde_json::json!({
            "event": "pipeline_resume_stale_data_invalidated",
            "level": "warn",
            "profile": self.state.profile.name,
            "invalidated_steps": invalidated,
            "latest_bar_date": latest_bar_date.map(|date| date.to_string()),
            "latest_market_close": latest_market_close.to_string(),
            "checkpoint_file": self.path.display().to_string(),
        }));
        Ok(invalidated.len())
    }

    pub fn finish(self) {        let completed = self.state.completed_steps.len();
        if self.path.exists() {
            let _ = fs::remove_file(&self.path);
        }
        log_event(serde_json::json!({
            "event": "pipeline_resume_checkpoint_finished",
            "level": "info",
            "profile": self.state.profile.name,
            "completed_steps": completed,
            "checkpoint_file": self.path.display().to_string(),
        }));
    }
}

fn checkpoint_path() -> PathBuf {
    paths::tmp_dir().join("mlai-trade-pipeline-resume.json")
}

fn utc_now() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string()
}

fn current_binary_fingerprint() -> String {
    let current = std::env::current_exe()
        .ok()
        .and_then(|path| {
            let metadata = fs::metadata(&path).ok()?;
            let modified = metadata
                .modified()
                .ok()
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map(|duration| duration.as_secs())
                .unwrap_or(0);
            Some(format!(
                "{}:{}:{}",
                path.display(),
                metadata.len(),
                modified
            ))
        })
        .unwrap_or_else(|| "unknown".to_string());
    current
}

fn read_state(path: &PathBuf) -> anyhow::Result<Option<PipelineResumeState>> {
    if !path.exists() {
        return Ok(None);
    }
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    match serde_json::from_str::<PipelineResumeState>(&text) {
        Ok(state) => Ok(Some(state)),
        Err(err) => {
            log_event(serde_json::json!({
                "event": "pipeline_resume_checkpoint_reset",
                "level": "warn",
                "reason": "invalid_json",
                "error": err.to_string(),
                "checkpoint_file": path.display().to_string(),
            }));
            let _ = fs::remove_file(path);
            Ok(None)
        }
    }
}

fn write_state(path: &PathBuf, state: &PipelineResumeState) -> anyhow::Result<()> {
    let content = serde_json::to_string_pretty(state)?;
    let tmp_path = path.with_file_name(format!(
        ".{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("mlai-trade-pipeline-resume.json")
    ));
    paths::write_private_file(&tmp_path, content)?;
    fs::rename(&tmp_path, path)?;
    let _ = paths::harden_file_if_exists(path);
    Ok(())
}

fn log_event(event: serde_json::Value) {
    for component in ["daemon", "data", "ml", "training"] {
        logging::append_component_event_lossy(component, event.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static TEST_COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn test_resume() -> PipelineResume {
        let id = TEST_COUNTER.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "mlai-trade-pipeline-resume-test-{}-{}.json",
            std::process::id(),
            id
        ));
        let now = utc_now();
        let state = PipelineResumeState {
            version: STATE_VERSION,
            profile: PipelineResumeProfile {
                name: "test".to_string(),
                parameters: BTreeMap::new(),
                binary_fingerprint: "test".to_string(),
            },
            started_at_utc: now.clone(),
            updated_at_utc: now,
            completed_steps: BTreeMap::new(),
            last_failed_step: None,
        };
        PipelineResume { path, state }
    }

    fn completed_step(id: &str, index: usize) -> CompletedStep {
        CompletedStep {
            id: id.to_string(),
            index,
            total: 4,
            label: id.to_string(),
            completed_at_utc: utc_now(),
        }
    }

    fn resume_with_steps(step_ids: &[(&str, usize)]) -> PipelineResume {
        let mut resume = test_resume();
        for (id, index) in step_ids {
            resume
                .state
                .completed_steps
                .insert(id.to_string(), completed_step(id, *index));
        }
        resume
    }

    const DATA_IDS: &[&str] = &["bars", "features"];

    fn date(year: i32, month: u32, day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(year, month, day).unwrap()
    }

    #[test]
    fn stale_bars_invalidate_data_steps_and_downstream() {
        let mut resume =
            resume_with_steps(&[("prep", 0), ("bars", 1), ("features", 2), ("train", 3)]);
        let invalidated = resume
            .invalidate_data_steps_if_bars_stale(DATA_IDS, Some(date(2026, 9, 15)), date(2026, 9, 16))
            .unwrap();
        assert_eq!(invalidated, 3);
        // "prep" (index 0, not a data step) survives; everything from the
        // earliest data step onward is dropped.
        assert!(resume.state.completed_steps.contains_key("prep"));
        assert!(!resume.state.completed_steps.contains_key("bars"));
        assert!(!resume.state.completed_steps.contains_key("features"));
        assert!(!resume.state.completed_steps.contains_key("train"));
    }

    #[test]
    fn current_bars_keep_completed_steps() {
        let mut resume = resume_with_steps(&[("bars", 1), ("features", 2)]);
        let invalidated = resume
            .invalidate_data_steps_if_bars_stale(DATA_IDS, Some(date(2026, 9, 16)), date(2026, 9, 16))
            .unwrap();
        assert_eq!(invalidated, 0);
        assert_eq!(resume.state.completed_steps.len(), 2);
    }

    #[test]
    fn missing_bars_invalidate_data_steps() {
        let mut resume = resume_with_steps(&[("bars", 1), ("features", 2)]);
        let invalidated = resume
            .invalidate_data_steps_if_bars_stale(DATA_IDS, None, date(2026, 9, 16))
            .unwrap();
        assert_eq!(invalidated, 2);
        assert!(resume.state.completed_steps.is_empty());
    }

    #[test]
    fn stale_bars_without_completed_data_steps_invalidate_nothing() {
        let mut resume = resume_with_steps(&[("prep", 0)]);
        let invalidated = resume
            .invalidate_data_steps_if_bars_stale(DATA_IDS, Some(date(2026, 9, 15)), date(2026, 9, 16))
            .unwrap();
        assert_eq!(invalidated, 0);
        assert!(resume.state.completed_steps.contains_key("prep"));
    }

    #[test]
    fn stale_bars_clear_matching_failed_step() {
        let mut resume =
            resume_with_steps(&[("bars", 1), ("features", 2), ("train", 3)]);
        resume.state.last_failed_step = Some(FailedStep {
            id: "features".to_string(),
            index: 2,
            total: 4,
            label: "features".to_string(),
            failed_at_utc: utc_now(),
            error: "boom".to_string(),
        });
        let invalidated = resume
            .invalidate_data_steps_if_bars_stale(DATA_IDS, Some(date(2026, 9, 15)), date(2026, 9, 16))
            .unwrap();
        assert_eq!(invalidated, 3);
        assert!(resume.state.last_failed_step.is_none());
    }

    #[test]
    fn stale_bars_keep_earlier_failed_step() {
        let mut resume = resume_with_steps(&[("prep", 0), ("bars", 1)]);
        resume.state.last_failed_step = Some(FailedStep {
            id: "prep".to_string(),
            index: 0,
            total: 4,
            label: "prep".to_string(),
            failed_at_utc: utc_now(),
            error: "boom".to_string(),
        });
        let invalidated = resume
            .invalidate_data_steps_if_bars_stale(DATA_IDS, Some(date(2026, 9, 15)), date(2026, 9, 16))
            .unwrap();
        assert_eq!(invalidated, 1);
        assert!(resume.state.last_failed_step.is_some());
    }
}
