use super::*;
use crate::line_budget::{BudgetConfig, LineScheduler};
use finance_ib::market::OptionContract;

fn at(text: &str) -> DateTime<Utc> {
    text.parse().unwrap()
}

fn date(text: &str) -> NaiveDate {
    text.parse().unwrap()
}

fn contract(id: i32, underlying: i32, expiry: &str, right: OptionRight) -> ConfirmedContract {
    ConfirmedContract {
        con_id: id,
        symbol: "SYNTH".into(),
        kind: ContractKind::Option(OptionContract {
            underlying_con_id: underlying,
            strike: "101.125".parse().unwrap(),
            expiry: date(expiry),
            right,
            multiplier: "100".parse().unwrap(),
        }),
        primary_exchange: None,
        liquid_hours: Vec::new(),
    }
}

fn handle(now: &str) -> LineHandle {
    let mut scheduler = LineScheduler::new(BudgetConfig::default(), Vec::new()).unwrap();
    Arc::get_mut(&mut scheduler.shared).unwrap().start = at(now);
    let handle = scheduler.handle();
    handle
        .0
        .state
        .lock()
        .unwrap()
        .interest
        .equity(&ConfirmedContract {
            con_id: 1,
            symbol: "SYNTH".into(),
            kind: ContractKind::Equity,
            primary_exchange: Some("ISLAND".into()),
            liquid_hours: Vec::new(),
        });
    handle
}

fn add(book: &mut InterestBook, contract: &ConfirmedContract, time: &str, value: &str) {
    let ContractKind::Option(option) = &contract.kind else {
        panic!()
    };
    assert!(book.record(
        contract,
        option.right,
        &value.parse().unwrap(),
        at(time),
        at(time)
    ));
}

#[tokio::test(start_paused = true)]
async fn two_dates_span_dst_and_match_exact_contracts_without_forward_filling_empty_buckets() {
    let handle = handle("2025-03-10T15:00:00Z");
    let expiry = "2025-03-10";
    let call = contract(101, 1, expiry, OptionRight::Call);
    let put = contract(102, 1, expiry, OptionRight::Put);
    let new = contract(103, 1, expiry, OptionRight::Put);
    {
        let mut state = handle.0.state.lock().unwrap();
        let book = &mut state.interest;
        add(book, &call, "2025-03-07T14:31:00Z", "9007199254740993");
        add(book, &put, "2025-03-07T14:31:01Z", "600");
        add(book, &call, "2025-03-07T14:51:00Z", "9007199254740995");
        book.discovery(date("2025-03-07"), true);
        // Same expiry, other underlying and same underlying, other expiry.
        add(
            book,
            &contract(201, 2, expiry, OptionRight::Call),
            "2025-03-10T13:30:00Z",
            "512",
        );
        add(
            book,
            &contract(202, 1, "2025-03-12", OptionRight::Put),
            "2025-03-10T13:30:00Z",
            "512",
        );
        // Reconfirmation after the weekend may preserve value but change scale.
        let mut call_reconfirmed = call.clone();
        let ContractKind::Option(fields) = &mut call_reconfirmed.kind else {
            panic!()
        };
        fields.strike = "101.1250".parse().unwrap();
        fields.multiplier = "100.0".parse().unwrap();
        add(
            book,
            &call_reconfirmed,
            "2025-03-10T13:31:00Z",
            "9007199254740992",
        );
        add(book, &call, "2025-03-10T13:32:00Z", "9007199254740996");
        add(book, &call, "2025-03-10T13:32:00Z", "9007199254740996");
        add(book, &new, "2025-03-10T13:33:00Z", "0.00");
        add(book, &put, "2025-03-10T13:36:00Z", "598");
        add(book, &call, "2025-03-10T13:54:00Z", "9007199254740994");
        book.confirm(date(expiry), &contract(104, 1, expiry, OptionRight::Call));
        book.discovery(date(expiry), true);
        state.discovery_complete = true;
    }
    let window = handle.option_interest(&InterestRequest::default()).unwrap();
    assert_eq!(window.underlying_con_id, Some(1));
    assert_eq!(window.expiry, date(expiry));
    assert_eq!(window.available_dates, [date("2025-03-07"), date(expiry)]);
    assert_eq!(
        window.available_expiries,
        [date(expiry), date("2025-03-12")]
    );
    assert_eq!(window.contracts.len(), 4);
    assert_eq!(window.contracts[3].current.as_ref().map(|m| &m.value), None);
    assert_eq!(window.current.candidate_contracts, 4);
    assert!(window.current.business_date.is_none());
    assert!(window.current.discovery_complete);
    let points = window.current.points;
    assert_eq!(
        points.iter().map(|p| p.minute).collect::<Vec<_>>(),
        [570, 575, 590]
    );
    assert_eq!(points[0].observed_contracts, 2);
    assert_eq!(points[0].calls.as_deref(), Some("9007199254740996"));
    assert_eq!(points[0].puts.as_deref(), Some("0"));
    let change = points[0].change.as_ref().unwrap();
    assert_eq!(change.matched_contracts, 1);
    assert_eq!(change.calls.as_deref(), Some("3"));
    assert!(change.puts.is_none());
    assert!(points[1].change.is_none());
    assert_eq!(points[2].observed_contracts, 3);
    assert_eq!(points[2].observed_at, at("2025-03-10T13:54:00Z"));
    let previous = window.previous.unwrap();
    assert_eq!(previous.session_date, date("2025-03-07"));
    assert_eq!(previous.points.len(), 2);
    let change = window.latest_change.unwrap();
    assert_eq!(change.matched_contracts, 2);
    assert_eq!(change.calls.as_deref(), Some("-1"));
    assert_eq!(change.puts.as_deref(), Some("-2"));
}

#[tokio::test(start_paused = true)]
async fn expired_contract_and_explicit_empty_day_do_not_depend_on_live_roster() {
    let handle = handle("2025-07-09T04:00:00Z");
    let expiry = "2025-07-08";
    let call = contract(11, 1, expiry, OptionRight::Call);
    {
        let mut state = handle.0.state.lock().unwrap();
        state.phase = SchedulerPhase::Reconnecting;
        let book = &mut state.interest;
        add(book, &call, "2025-07-07T16:00:00Z", "40");
        add(book, &call, "2025-07-09T03:59:59Z", "0");
        let now = at("2025-07-09T04:00:00Z");
        assert!(!book.record(&call, OptionRight::Call, &"60".parse().unwrap(), now, now));
    }
    let empty = handle.option_interest(&InterestRequest::default()).unwrap();
    assert_eq!(empty.expiry, date("2025-07-09"));
    assert!(empty.current.points.is_empty());
    let query = InterestRequest {
        symbol: Some("synth".into()),
        expiry: Some(date(expiry)),
        compare_date: Some(date("2025-07-06")),
        ..InterestRequest::default()
    };
    let window = handle.option_interest(&query).unwrap();
    assert_eq!(window.phase, SchedulerPhase::Reconnecting);
    assert_eq!(window.current.session_date, date(expiry));
    assert_eq!(window.current.points[0].calls.as_deref(), Some("0"));
    assert_eq!(window.current.points[0].puts, None);
    assert!(window.previous.unwrap().points.is_empty());
    assert!(window.latest_change.is_none());
    assert_eq!(window.available_dates, [date("2025-07-07"), date(expiry)]);
    tokio::time::advance(std::time::Duration::from_secs(7 * 86400)).await;
    let old = handle.option_interest(&query).unwrap();
    assert!(old.current.points.is_empty());
    assert!(old.available_dates.is_empty());
    assert!(old.available_expiries.is_empty());
}

#[test]
fn rejects_invalid_stale_or_future_ticks_and_marks_caps() {
    let mut book = InterestBook::default();
    let contract = contract(11, 1, "2025-03-07", OptionRight::Call);
    let now = at("2025-03-07T16:10:00Z");
    let day = date("2025-03-07");
    let value = "1".parse().unwrap();
    for bad in ["-1", "0.5"] {
        assert!(!book.record(
            &contract,
            OptionRight::Call,
            &bad.parse().unwrap(),
            now,
            now
        ));
    }
    assert!(!book.record(&contract, OptionRight::Put, &value, now, now));
    assert!(!book.record(
        &contract,
        OptionRight::Call,
        &value,
        now + chrono::TimeDelta::seconds(2),
        now
    ));
    assert!(book.record(
        &contract,
        OptionRight::Call,
        &value,
        now + chrono::TimeDelta::microseconds(100),
        now
    ));
    assert_eq!(book.days[&day].series[&(1, day)][&11].samples[0].at, now);
    add(&mut book, &contract, "2025-03-07T16:10:00Z", "5");
    assert!(!book.record(
        &contract,
        OptionRight::Call,
        &value,
        at("2025-03-07T16:09:59Z"),
        now
    ));
    book.days.get_mut(&day).unwrap().samples = MAX_SAMPLES_PER_DAY;
    let later = at("2025-03-07T16:15:00Z");
    assert!(book.record(&contract, OptionRight::Call, &value, later, later));
    assert!(book.days[&day].truncated);
    assert_eq!(book.days[&day].series[&(1, day)][&11].samples.len(), 1);
    assert_eq!(book.days[&day].series[&(1, day)][&11].samples[0].value, 5);
    book.prune(date("2025-03-14"));
    assert!(book.days.is_empty());
}

#[tokio::test(start_paused = true)]
async fn live_projection_keeps_unpriced_candidates_and_drops_stale_or_wrong_session_quotes() {
    use crate::option_exposure::{DealerScenario, DecimalObservation, TimingPolicy, evaluate};
    let handle = handle("2025-03-10T14:01:00Z");
    let day = "2025-03-10";
    let id = "SYNTH.NASDAQ".parse().unwrap();
    let valued = contract(101, 1, day, OptionRight::Call);
    let missing = contract(102, 1, day, OptionRight::Put);
    let spot = DecimalObservation {
        value: "100".parse().unwrap(),
        observed_at: at("2025-03-10T14:00:59Z"),
    };
    {
        let mut state = handle.0.state.lock().unwrap();
        state.phase = SchedulerPhase::Online;
        state.discovery_complete = true;
        state.live_quotes.insert(1, spot.clone());
        state.model_gamma.insert(
            101,
            DecimalObservation {
                value: "0.02".parse().unwrap(),
                observed_at: at("2025-03-10T14:00:58Z"),
            },
        );
        state.interest.discovery(date(day), true);
        add(&mut state.interest, &valued, "2025-03-10T13:31:00Z", "3");
        add(&mut state.interest, &missing, "2025-03-10T13:32:00Z", "4");
        state.options.insert(101, valued);
        state.options.insert(102, missing);
    }
    let chain = handle.live_exposure(&id).unwrap();
    let policy = TimingPolicy {
        max_spot_age_seconds: 60,
        max_gamma_age_seconds: 300,
        max_spot_gamma_skew_seconds: 60,
    };
    let report = evaluate(&chain, DealerScenario::Absolute, policy, None).unwrap();
    let view = report.zero_dte;
    assert_eq!(view.totals.absolute.unwrap().as_str(), "600");
    assert_eq!(view.coverage.valid_contracts, 1);
    assert_eq!(view.coverage.candidate_contracts, 2);
    assert_eq!(view.coverage.exclusions.missing_gamma, 1);
    assert_eq!(view.coverage.total_open_interest.unwrap().as_str(), "7");
    assert_eq!(view.coverage.unconfirmed_open_interest_dates, 2);
    assert!(
        handle
            .live_exposure(&"SYNTH.ARCA".parse().unwrap())
            .is_none()
    );
    tokio::time::advance(std::time::Duration::from_secs(301)).await;
    let chain = handle.live_exposure(&id).unwrap();
    let stale = evaluate(&chain, DealerScenario::Absolute, policy, None).unwrap();
    assert!(stale.zero_dte.totals.absolute.is_none());
    {
        let mut state = handle.0.state.lock().unwrap();
        let ContractKind::Option(fields) = &mut state.options.get_mut(&101).unwrap().kind else {
            panic!()
        };
        fields.multiplier = "50".parse().unwrap();
    }
    let revised = handle.live_exposure(&id).unwrap();
    assert!(!revised.universe_complete);
    assert_eq!(revised.contracts.len(), 1);
    assert_eq!(
        revised.contracts[0].right,
        crate::option_exposure::OptionRight::Put
    );
    // Reusing an id under another expiration may never export two contracts.
    {
        let mut state = handle.0.state.lock().unwrap();
        let updated = contract(101, 1, "2025-03-11", OptionRight::Call);
        add(&mut state.interest, &updated, "2025-03-10T14:05:00Z", "7");
        state.confirm_option(date(day), updated);
    }
    let revised = handle.live_exposure(&id).unwrap();
    assert!(!revised.universe_complete);
    assert_eq!(revised.contracts.len(), 2);
    assert_eq!(revised.contracts[1].expiry, date("2025-03-11"));
    assert!(revised.contracts[1].gamma.is_none());
    handle.0.state.lock().unwrap().phase = SchedulerPhase::Reconnecting;
    assert!(handle.live_exposure(&id).is_none());
    handle.0.state.lock().unwrap().phase = SchedulerPhase::Online;
    tokio::time::advance(std::time::Duration::from_secs(86400)).await;
    assert!(handle.live_exposure(&id).is_none());
}
