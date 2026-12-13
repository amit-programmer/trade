# Graph Report - trade  (2026-11-27)

## Corpus Check
- cluster-only mode — file stats not available

## Summary
- 638 nodes · 1661 edges · 26 communities (19 shown, 7 thin omitted)
- Extraction: 96% EXTRACTED · 4% INFERRED · 0% AMBIGUOUS · INFERRED: 62 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `f2c98cfa`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- PaperBroker
- DeltaTestnetBroker
- telegram_listener_loop
- Any
- test_institutional_guards.py
- engine_backtester_gold.py
- trader_bot.py
- main
- test_autonomous_and_dual_mode.py
- server.py
- run_cycle
- engine_backtester.py
- enrich_setup_intelligence
- json
- time
- trader-bot
- services
- test_websocket_dead_client_cleanup
- run_monte_carlo_simulation
- engine_delta_broker.py
- run_test
- detect_setup
- record_critical_crash
- handle_telegram_sentiment
- OrderPlaceRequest
- deploy.sh

## God Nodes (most connected - your core abstractions)
1. `telegram_listener_loop()` - 42 edges
2. `PaperBroker` - 30 edges
3. `scrub()` - 30 edges
4. `send_telegram()` - 27 edges
5. `DeltaTestnetBroker` - 26 edges
6. `run_cycle()` - 24 edges
7. `main()` - 24 edges
8. `BinanceClient` - 22 edges
9. `handle_telegram_start()` - 21 edges
10. `enrich_setup_intelligence()` - 20 edges

## Surprising Connections (you probably didn't know these)
- `_bg_telegram_alert()` --calls--> `send_telegram()`  [EXTRACTED]
  server.py → trader_bot.py
- `test_maintenance_guards()` --calls--> `PaperBroker`  [EXTRACTED]
  test_operational_maintenance.py → engine_paper_broker.py
- `run_production_readiness_test()` --calls--> `Setup`  [EXTRACTED]
  test_production_readiness.py → trader_bot.py
- `test_guards()` --calls--> `Setup`  [EXTRACTED]
  test_risk_and_sanity_guards.py → trader_bot.py
- `index_dashboard()` --calls--> `get_crypto_sentiment()`  [EXTRACTED]
  server.py → engine_macro_filter.py

## Import Cycles
- None detected.

## Communities (26 total, 7 thin omitted)

### Community 0 - "PaperBroker"
Cohesion: 0.05
Nodes (16): PaperBroker, record_trade_audit(), RiskBudgetManager, get_micro_agents_status(), get_paper_trades(), test_autonomous_dynamic_exit_mss(), test_closed_positions_normalization(), test_manual_close_early_endpoint() (+8 more)

### Community 2 - "telegram_listener_loop"
Cohesion: 0.07
Nodes (25): get_bot_info(), handle_telegram_whales(), is_telegram_admin(), scrub(), send_telegram(), send_telegram_chart_alert(), send_telegram_msg(), telegram_ban_member() (+17 more)

### Community 3 - "Any"
Cohesion: 0.08
Nodes (27): check_macro_event_block(), approve_paper_trade(), close_delta_position(), emergency_stop_kill_switch(), get_adaptive_config_endpoint(), get_agents_endpoint(), _get_cached_index_html(), get_delta_positions() (+19 more)

### Community 4 - "test_institutional_guards.py"
Cohesion: 0.09
Nodes (20): calculate_fee_adjusted_breakeven(), check_trade_stage(), generate_exit_plan(), calculate_fee_adjusted_breakeven(), check_anti_tilt_lockout(), check_correlation_risk(), check_flash_crash_circuit_breaker(), check_funding_rate_gate() (+12 more)

### Community 5 - "engine_backtester_gold.py"
Cohesion: 0.10
Nodes (14): calculate_atr(), fetch_gold_candles(), main(), print_gold_report(), resample_candles_to_1h(), resample_to_daily(), run_gold_backtest(), calculate_commodity_position() (+6 more)

### Community 6 - "trader_bot.py"
Cohesion: 0.07
Nodes (7): acquire_bot_pid_lock(), ask_groq_trading_question(), is_high_confidence_setup(), _is_pid_running(), is_spam_message(), _kill_pid(), parse_duration_sec()

### Community 7 - "main"
Cohesion: 0.11
Nodes (17): get_status(), test_cross_process_state_synchronization(), test_dual_mode_toggle_state(), test_maintenance_guards(), env_str(), get_execution_mode(), get_sheet_link(), keep_alive_pinger_loop() (+9 more)

### Community 8 - "test_autonomous_and_dual_mode.py"
Cohesion: 0.15
Nodes (9): apply_adaptive_config_to_strategy(), clamp_parameter(), load_adaptive_config(), run_adaptive_self_tuning(), save_adaptive_config(), test_adaptive_config_lifecycle(), test_delta_close_position_on_exchange(), test_sheet_headers_specification() (+1 more)

### Community 9 - "server.py"
Cohesion: 0.11
Nodes (7): check_crowded_funding_filter(), get_crypto_sentiment(), evaluate_whale_alignment(), get_whale_derivatives_data(), get_sentiment(), get_whales(), TerminalLogHandler

### Community 10 - "run_cycle"
Cohesion: 0.15
Nodes (14): BinanceClient, BinanceError, build_daily_row(), compute_trend(), generate_daily_bias_screener(), generate_market_ai_suggestions_batch(), get_daily_levels(), handle_telegram_charts() (+6 more)

### Community 11 - "engine_backtester.py"
Cohesion: 0.13
Nodes (12): calculate_atr(), calculate_ema_series(), combine_backtest_stats(), compute_htf_trend(), fetch_historical_candles(), main(), overlap_percent(), print_report() (+4 more)

### Community 12 - "enrich_setup_intelligence"
Cohesion: 0.17
Nodes (13): dispatch_setup_execution(), enrich_setup_intelligence(), fmt_price(), fmt_ts(), format_ai_insight_text(), format_alert(), generate_ai_insight(), generate_and_upload_chart() (+5 more)

### Community 14 - "time"
Cohesion: 0.15
Nodes (9): main(), print_banner(), stream_output(), _bg_fetch_market_summary(), _bg_fetch_orderbook(), get_market_summary_data(), get_market_summary_endpoint(), get_orderbook_data() (+1 more)

### Community 15 - "trader-bot"
Cohesion: 0.12
Nodes (15): context, dockerfile, driver, options, max-file, max-size, services, trader-bot (+7 more)

### Community 16 - "services"
Cohesion: 0.12
Nodes (15): key, sync, value, services, autoDeploy, buildCommand, env, envVars (+7 more)

### Community 17 - "test_websocket_dead_client_cleanup"
Cohesion: 0.18
Nodes (3): ConnectionManager, run_coro(), test_websocket_dead_client_cleanup()

### Community 20 - "run_test"
Cohesion: 0.23
Nodes (4): cloudinary_configured(), flush_sheet_queue(), run_test(), SheetsLogger

### Community 21 - "detect_setup"
Cohesion: 0.25
Nodes (5): _detect_long(), detect_setup(), StrategyConfig, _swing_idx(), zones_overlap()

### Community 22 - "record_critical_crash"
Cohesion: 0.33
Nodes (5): record_critical_crash(), setup_exception_hooks(), _sys_excepthook(), _threading_excepthook(), setup_logging()

## Knowledge Gaps
- **7 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `DeltaTestnetBroker` connect `DeltaTestnetBroker` to `test_autonomous_and_dual_mode.py`, `engine_delta_broker.py`, `trader_bot.py`?**
  _High betweenness centrality (0.121) - this node is a cross-community bridge._
- **Should `PaperBroker` be split into smaller, more focused modules?**
  _Cohesion score 0.054385964912280704 - nodes in this community are weakly interconnected._
- **Why does `PaperBroker` connect `PaperBroker` to `json`, `trader_bot.py`, `main`?**
  _High betweenness centrality (0.053) - this node is a cross-community bridge._
- **Should `DeltaTestnetBroker` be split into smaller, more focused modules?**
  _Cohesion score 0.08599290780141844 - nodes in this community are weakly interconnected._
- **Why does `RiskBudgetManager` connect `PaperBroker` to `test_institutional_guards.py`, `json`, `trader_bot.py`?**
  _High betweenness centrality (0.028) - this node is a cross-community bridge._
- **Should `telegram_listener_loop` be split into smaller, more focused modules?**
  _Cohesion score 0.06826241134751773 - nodes in this community are weakly interconnected._
- **Should `Any` be split into smaller, more focused modules?**
  _Cohesion score 0.08246225319396051 - nodes in this community are weakly interconnected._