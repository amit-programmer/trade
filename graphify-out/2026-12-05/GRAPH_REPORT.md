# Graph Report - trade  (2026-12-04)

## Corpus Check
- 35 files · ~98,330 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 8 file(s) not represented in the graph (top: (none) 4, .bat 2, .example 1)

## Summary
- 864 nodes · 2286 edges · 41 communities (32 shown, 9 thin omitted)
- Extraction: 98% EXTRACTED · 2% INFERRED · 0% AMBIGUOUS · INFERRED: 40 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Community Hubs (Navigation)
- server.py
- engine_gold_strategy.py
- telegram_listener_loop
- telegram_listener_loop
- test_institutional_guards.py
- engine_backtester.py
- trader_bot.py
- main
- test_autonomous_and_dual_mode.py
- run_cycle
- BinanceClient
- telegram_listener_loop
- json
- time
- Any
- test_production_readiness.py
- test_websocket_dead_client_cleanup
- run_monte_carlo_simulation
- engine_delta_broker.py
- run_test
- trader_bot_backup_01.py
- record_critical_crash
- engine_backtester_backup_01.py
- OrderPlaceRequest
- deploy.sh
- run_cycle
- enrich_setup_intelligence
- Any
- test_autonomous_and_dual_mode.py
- engine_backtester_gold.py
- detect_setup
- time
- get_crypto_sentiment
- get_sheet_link
- requests
- test_risk_and_sanity_guards.py
- SheetsLogger
- record_critical_crash
- telegram_ban_member
- OrderPlaceRequest

## God Nodes (most connected - your core abstractions)
1. `telegram_listener_loop()` - 42 edges
2. `telegram_listener_loop()` - 42 edges
3. `PaperBroker` - 31 edges
4. `scrub()` - 30 edges
5. `scrub()` - 30 edges
6. `DeltaTestnetBroker` - 27 edges
7. `send_telegram()` - 27 edges
8. `BinanceClient` - 22 edges
9. `run_cycle()` - 22 edges
10. `run_cycle()` - 22 edges

## Surprising Connections (you probably didn't know these)
- `_bg_telegram_alert()` --calls--> `send_telegram()`  [EXTRACTED]
  server.py → trader_bot.py
- `get_adaptive_config_endpoint()` --calls--> `load_adaptive_config()`  [EXTRACTED]
  server.py → engine_adaptive_tuner.py
- `dispatch_setup_execution()` --calls--> `load_adaptive_config()`  [EXTRACTED]
  trader_bot_backup_01.py → engine_adaptive_tuner.py
- `telegram_listener_loop()` --calls--> `load_adaptive_config()`  [EXTRACTED]
  trader_bot_backup_01.py → engine_adaptive_tuner.py
- `dispatch_setup_execution()` --calls--> `load_adaptive_config()`  [EXTRACTED]
  trader_bot.py → engine_adaptive_tuner.py

## Import Cycles
- None detected.

## Communities (41 total, 9 thin omitted)

### Community 0 - "server.py"
Cohesion: 0.13
Nodes (11): approve_paper_trade(), close_delta_position(), emergency_stop_kill_switch(), manual_close_trade(), pause_scanning(), reject_paper_trade(), resume_scanning(), run_tuner_endpoint() (+3 more)

### Community 1 - "engine_gold_strategy.py"
Cohesion: 0.17
Nodes (8): calculate_commodity_position(), calculate_ema(), dxy_is_rising(), get_gold_trend(), is_gold_session(), is_high_impact_news_in_30_min(), load_gold_config(), validate_gold_trade_preconditions()

### Community 3 - "telegram_listener_loop"
Cohesion: 0.06
Nodes (27): ask_groq_trading_question(), get_bot_info(), handle_telegram_sentiment(), handle_telegram_trading_question(), handle_telegram_whales(), is_telegram_admin(), scrub(), send_telegram() (+19 more)

### Community 4 - "test_institutional_guards.py"
Cohesion: 0.10
Nodes (10): apply_adaptive_config_to_strategy(), clamp_parameter(), load_adaptive_config(), run_adaptive_self_tuning(), save_adaptive_config(), ConnectionManager, test_adaptive_config_lifecycle(), run_coro() (+2 more)

### Community 5 - "engine_backtester.py"
Cohesion: 0.12
Nodes (13): calculate_atr(), calculate_ema_series(), combine_backtest_stats(), compute_htf_trend(), fetch_historical_candles(), load_symbol_config(), main(), overlap_percent() (+5 more)

### Community 6 - "trader_bot.py"
Cohesion: 0.07
Nodes (11): acquire_bot_pid_lock(), _detect_long(), detect_setup(), _is_pid_running(), is_spam_message(), _kill_pid(), parse_duration_sec(), StrategyConfig (+3 more)

### Community 7 - "main"
Cohesion: 0.06
Nodes (10): PaperBroker, record_trade_audit(), get_paper_trades(), test_autonomous_dynamic_exit_mss(), test_closed_positions_normalization(), test_manual_close_early_endpoint(), run_e2e_test(), test_audit_trail_and_net_pnl() (+2 more)

### Community 8 - "test_autonomous_and_dual_mode.py"
Cohesion: 0.11
Nodes (17): check_anti_tilt_lockout(), check_correlation_risk(), check_flash_crash_circuit_breaker(), check_funding_rate_gate(), check_market_spread(), check_stale_trade_ttl(), get_weekend_risk_multiplier(), reset_circuit_breaker() (+9 more)

### Community 9 - "run_cycle"
Cohesion: 0.12
Nodes (21): build_daily_row(), compute_trend(), dispatch_setup_execution(), enrich_setup_intelligence(), fmt_price(), fmt_ts(), format_ai_insight_text(), format_alert() (+13 more)

### Community 11 - "BinanceClient"
Cohesion: 0.23
Nodes (4): BinanceClient, BinanceError, evaluate_autonomous_dynamic_exit(), paper_position_tracker_loop()

### Community 12 - "telegram_listener_loop"
Cohesion: 0.06
Nodes (28): ask_groq_trading_question(), generate_market_ai_suggestions_batch(), get_bot_info(), handle_telegram_charts(), handle_telegram_sentiment(), handle_telegram_trading_question(), handle_telegram_whales(), is_telegram_admin() (+20 more)

### Community 13 - "json"
Cohesion: 0.12
Nodes (15): context, dockerfile, driver, options, max-file, max-size, services, trader-bot (+7 more)

### Community 14 - "time"
Cohesion: 0.12
Nodes (15): key, sync, value, services, autoDeploy, buildCommand, env, envVars (+7 more)

### Community 15 - "Any"
Cohesion: 0.24
Nodes (4): _df_to_trend_candles(), get_htf_trend(), is_high_confidence_setup(), telegram_edit_reply_markup()

### Community 16 - "test_production_readiness.py"
Cohesion: 0.14
Nodes (10): run_production_readiness_test(), _handle_signal(), record_critical_crash(), run_health_check(), setup_exception_hooks(), _sys_excepthook(), _threading_excepthook(), setup_logging() (+2 more)

### Community 17 - "test_websocket_dead_client_cleanup"
Cohesion: 0.21
Nodes (6): calculate_fee_adjusted_breakeven(), check_trade_stage(), generate_exit_plan(), validate_min_rr(), calculate_fee_adjusted_breakeven(), test_fee_adjusted_breakeven()

### Community 18 - "run_monte_carlo_simulation"
Cohesion: 0.19
Nodes (3): RiskBudgetManager, test_correlation_guard_and_weekly_stop(), test_risk_budget_manager_multiplier()

### Community 19 - "engine_delta_broker.py"
Cohesion: 0.17
Nodes (7): cloudinary_configured(), flush_sheet_queue(), keep_alive_pinger_loop(), main(), run_test(), sheets_enabled(), SheetsLogger

### Community 20 - "run_test"
Cohesion: 0.26
Nodes (3): main(), print_banner(), stream_output()

### Community 21 - "trader_bot_backup_01.py"
Cohesion: 0.06
Nodes (22): acquire_bot_pid_lock(), build_daily_row(), env_str(), get_sheet_link(), _handle_signal(), is_high_confidence_setup(), _is_pid_running(), is_spam_message() (+14 more)

### Community 23 - "engine_backtester_backup_01.py"
Cohesion: 0.09
Nodes (17): calculate_atr(), calculate_ema_series(), combine_backtest_stats(), compute_htf_trend(), fetch_historical_candles(), main(), overlap_percent(), print_report() (+9 more)

### Community 26 - "run_cycle"
Cohesion: 0.13
Nodes (14): BinanceClient, compute_trend(), evaluate_autonomous_dynamic_exit(), flush_sheet_queue(), generate_daily_bias_screener(), get_daily_levels(), get_execution_mode(), get_htf_trend() (+6 more)

### Community 27 - "enrich_setup_intelligence"
Cohesion: 0.18
Nodes (13): cloudinary_configured(), dispatch_setup_execution(), enrich_setup_intelligence(), fmt_price(), fmt_ts(), format_ai_insight_text(), format_alert(), generate_ai_insight() (+5 more)

### Community 28 - "Any"
Cohesion: 0.16
Nodes (14): get_adaptive_config_endpoint(), get_agents_endpoint(), get_delta_positions(), get_delta_status(), get_delta_wallet(), get_macro_events(), get_market_summary_endpoint(), get_mode_endpoint() (+6 more)

### Community 29 - "test_autonomous_and_dual_mode.py"
Cohesion: 0.18
Nodes (10): toggle_mode_endpoint(), test_cross_process_state_synchronization(), test_delta_close_position_on_exchange(), test_dual_mode_toggle_state(), test_sheet_headers_specification(), get_execution_mode(), load_state(), new_stats() (+2 more)

### Community 30 - "engine_backtester_gold.py"
Cohesion: 0.20
Nodes (7): calculate_atr(), fetch_gold_candles(), main(), print_gold_report(), resample_candles_to_1h(), resample_to_daily(), run_gold_backtest()

### Community 31 - "detect_setup"
Cohesion: 0.16
Nodes (6): BinanceError, _detect_long(), detect_setup(), StrategyConfig, _swing_idx(), zones_overlap()

### Community 32 - "time"
Cohesion: 0.26
Nodes (7): _bg_fetch_market_summary(), _bg_fetch_orderbook(), get_market_summary_data(), get_orderbook_data(), place_order_endpoint(), _bg_telegram_alert(), websocket_terminal()

### Community 33 - "get_crypto_sentiment"
Cohesion: 0.24
Nodes (4): check_crowded_funding_filter(), check_macro_event_block(), get_crypto_sentiment(), get_micro_agents_status()

### Community 34 - "get_sheet_link"
Cohesion: 0.22
Nodes (5): _get_cached_index_html(), get_status(), index_dashboard(), env_str(), get_sheet_link()

### Community 38 - "record_critical_crash"
Cohesion: 0.33
Nodes (5): record_critical_crash(), setup_exception_hooks(), _sys_excepthook(), _threading_excepthook(), setup_logging()

### Community 39 - "telegram_ban_member"
Cohesion: 0.33
Nodes (3): telegram_ban_member(), telegram_kick_member(), telegram_unban_member()

## Knowledge Gaps
- **9 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `DeltaTestnetBroker` connect `telegram_listener_loop` to `os`, `test_institutional_guards.py`, `trader_bot_backup_01.py`, `trader_bot.py`?**
  _High betweenness centrality (0.096) - this node is a cross-community bridge._
- **Should `server.py` be split into smaller, more focused modules?**
  _Cohesion score 0.12681159420289856 - nodes in this community are weakly interconnected._
- **Why does `PaperBroker` connect `main` to `test_risk_and_sanity_guards.py`, `trader_bot.py`, `os`, `test_websocket_dead_client_cleanup`, `trader_bot_backup_01.py`?**
  _High betweenness centrality (0.043) - this node is a cross-community bridge._
- **Should `telegram_listener_loop` be split into smaller, more focused modules?**
  _Cohesion score 0.08599290780141844 - nodes in this community are weakly interconnected._
- **Why does `RiskBudgetManager` connect `run_monte_carlo_simulation` to `test_risk_and_sanity_guards.py`, `trader_bot.py`, `main`, `test_autonomous_and_dual_mode.py`, `os`, `test_websocket_dead_client_cleanup`, `trader_bot_backup_01.py`?**
  _High betweenness centrality (0.024) - this node is a cross-community bridge._
- **Should `telegram_listener_loop` be split into smaller, more focused modules?**
  _Cohesion score 0.06196078431372549 - nodes in this community are weakly interconnected._
- **Should `test_institutional_guards.py` be split into smaller, more focused modules?**
  _Cohesion score 0.10476190476190476 - nodes in this community are weakly interconnected._