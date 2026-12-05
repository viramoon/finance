#[path = "support/paper_mode.rs"]
mod paper_mode;

use finance_ib::{ConnectionManager, IbConfig, IbTransport, historical::MinuteRequest};
use paper_mode::require_paper;

#[tokio::test]
#[ignore = "requires an authenticated local paper Gateway and an authorized history window"]
async fn opt_in_paper_historical_minute() {
    assert_eq!(
        std::env::var("IB_HISTORY_PAPER_TEST").as_deref(),
        Ok("1"),
        "explicit opt-in required"
    );
    let root = std::path::PathBuf::from(std::env::var_os("FERTILE_DATA_ROOT").unwrap());
    let start = std::env::var("IB_HISTORY_START_UNIX").unwrap();
    let end = std::env::var("IB_HISTORY_END_UNIX").unwrap();
    let request = MinuteRequest::parse("SPY", &start, &end).unwrap();
    let config_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config");
    let config = require_paper(IbConfig::from_environment(&config_dir, "cloudbox")).unwrap();
    let bars = ConnectionManager::new(config, IbTransport)
        .unwrap()
        .historical_minute(request, &root)
        .await
        .unwrap();
    assert!(!bars.is_empty());
}
