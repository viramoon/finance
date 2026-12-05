use ibapi::{
    Client, Error,
    replay::{MarketReplay, MarketWrite},
};
use std::time::Duration;
use tokio::time::timeout;

// MarketReplay builds its inputs from the SDK's generated protobuf messages
// with fixed synthetic IDs and no connection to a gateway.
#[tokio::test]
async fn protected_handshake_rejects_explicitly_writable_api() {
    assert!(matches!(
        MarketReplay::private_handshake(Some(false)).await,
        Err(Error::WritableApi)
    ));
    for status in [Some(true), None] {
        assert_eq!(
            MarketReplay::private_handshake(status).await.unwrap(),
            [
                MarketWrite::StartApi(Some(91)),
                MarketWrite::ReadConfig(Some(0))
            ]
        );
    }
}

#[tokio::test]
async fn protected_transport_rejects_unscoped_account_reads() {
    let (replay, client) =
        MarketReplay::open_with_builder(Client::builder().protect_private_session()).unwrap();
    assert!(matches!(
        client.positions().await,
        Err(Error::InvalidArgument(code)) if code == "IB_PRIVATE_REQUEST_REJECTED"
    ));
    assert!(replay.writes().is_empty());
    client.disconnect().await;
}

#[tokio::test]
async fn protected_transport_rejects_trading_request_headers_before_write() {
    let (replay, client) =
        MarketReplay::open_with_builder(Client::builder().protect_private_session()).unwrap();
    replay.check_trading_header_guard().await.unwrap();
    assert!(replay.writes().is_empty());
    client.disconnect().await;
}

#[tokio::test]
async fn protected_dispatcher_redacts_notice_and_stops_on_writable_api() {
    let (replay, client) =
        MarketReplay::open_with_builder(Client::builder().protect_private_session()).unwrap();
    let mut notices = client.notice_stream().unwrap();
    replay
        .notice_text(
            -1,
            162,
            "Pacing for synthetic account DU98765432 and synthetic password",
        )
        .await
        .unwrap();
    let notice = timeout(Duration::from_secs(1), notices.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(notice.message, "pacing");
    assert!(notice.advanced_order_reject_json.is_empty());

    replay.read_only_config(Some(false)).await.unwrap();
    timeout(Duration::from_secs(1), async {
        while client.is_connected() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(client.writable_api_detected());
    client.disconnect().await;
    assert!(replay.writes().is_empty());
}
