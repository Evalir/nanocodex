pub const FAMILY: &str = "gatelog";

pub const VERSION: u8 = 1;

pub const SHARD_FAMILY: &str = "gatelog_shard";

pub const SHARD_VERSION: u8 = 1;

const SHARD_RELEASES: [(u8, Option<&str>); 1] = [(SHARD_VERSION, None)];

const RELEASES: [(u8, Option<&str>); 1] = [(VERSION, None)];

#[must_use]
pub fn releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(VERSION),
        "the newest gate log format is registered last"
    );
    formats
}

#[must_use]
pub fn shard_releases() -> Vec<(u8, Option<&'static str>)> {
    let formats = SHARD_RELEASES.to_vec();
    assert_eq!(
        formats.last().map(|(format, _)| *format),
        Some(SHARD_VERSION),
        "the newest gate shard format is registered last"
    );
    formats
}
