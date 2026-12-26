//! The process and run settings are values a file fills, each setter reaches them, and
//! `non_defaults` names what differs.

use std::time::Duration;

use coqui_builder::Partial;
use coqui_transport::process::{
    ErrorOutput, Launch, Process, ProcessBuilder, ProcessSettings, RunSettings,
};

fn from_toml(text: &str) -> Result<ProcessSettings, String> {
    toml::from_str::<Partial<ProcessSettings>>(text)
        .map_err(|e| e.to_string())?
        .build()
        .map_err(|e| e.to_string())
}

#[test]
fn an_empty_file_is_every_default() {
    let settings = from_toml("").unwrap();
    assert_eq!(settings, ProcessSettings::new());
    assert!(settings.non_defaults().is_empty());
}

#[test]
fn a_file_sets_each_key_and_unknown_keys_are_refused() {
    let settings = from_toml("stderr = \"inherit\"\nstderr_tail = 10\nconsole = true").unwrap();
    assert_eq!(settings.stderr, ErrorOutput::Inherit);
    assert_eq!(settings.stderr_tail, 10);
    assert!(settings.console);
    let keys: Vec<String> = settings
        .non_defaults()
        .into_iter()
        .map(|n| n.setting)
        .collect();
    assert_eq!(keys, ["console", "stderr", "stderr_tail"]);
    assert!(from_toml("stderr_taill = 1").is_err());
    assert!(from_toml("stderr = \"elsewhere\"").is_err());
}

#[test]
fn the_setters_reach_the_settings_and_a_launch_is_required() {
    let builder = ProcessBuilder::new()
        .stderr(ErrorOutput::Discard)
        .stderr_tail(7)
        .console(true);
    let keys: Vec<String> = builder
        .non_defaults()
        .into_iter()
        .map(|n| n.setting)
        .collect();
    assert_eq!(keys, ["console", "stderr", "stderr_tail"]);
    let missing = builder.build().unwrap_err().to_string();
    assert!(missing.contains("launch"), "{missing}");
    let builder = ProcessBuilder::new().launch(Launch::new("x"));
    assert!(builder.non_defaults().is_empty());
}

fn run_from_toml(text: &str) -> Result<RunSettings, String> {
    toml::from_str::<Partial<RunSettings>>(text)
        .map_err(|e| e.to_string())?
        .build()
        .map_err(|e| e.to_string())
}

#[test]
fn every_run_limit_has_its_default_and_a_key() {
    let settings = run_from_toml("").unwrap();
    assert_eq!(settings, RunSettings::new());
    assert_eq!(settings.time_limit, Duration::from_secs(60));
    assert_eq!(settings.max_stdout, 16 * 1024 * 1024);
    assert_eq!(settings.stderr_tail, Process::DEFAULT_STDERR_TAIL);
    assert_eq!(settings.linger, Duration::from_millis(500));
    assert!(settings.non_defaults().is_empty());

    let settings =
        run_from_toml("time_limit = \"1.5m\"\nmax_stdout = 7\nstderr_tail = 0\nlinger = \"2s\"")
            .unwrap();
    assert_eq!(settings.time_limit, Duration::from_secs(90));
    assert_eq!(settings.max_stdout, 7);
    assert_eq!(settings.stderr_tail, 0);
    assert_eq!(settings.linger, Duration::from_secs(2));
    let keys: Vec<String> = settings
        .non_defaults()
        .into_iter()
        .map(|n| n.setting)
        .collect();
    assert_eq!(keys, ["linger", "max_stdout", "stderr_tail", "time_limit"]);
    assert!(run_from_toml("max_stdin = 1").is_err());
}
