# Graph Report - trade  (2026-12-05)

## Corpus Check
- 35 files · ~98,971 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 8 file(s) not represented in the graph (top: (none) 4, .bat 2, .example 1)

## Summary
- 870 nodes · 2305 edges · 41 communities (35 shown, 6 thin omitted)
- Extraction: 98% EXTRACTED · 2% INFERRED · 0% AMBIGUOUS · INFERRED: 40 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `f2c98cfa`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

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
- json
- BinanceClient
- telegram_listener_loop
- json
- time
- validate_setup_guards
- test_production_readiness.py
- record_critical_crash
- run_monte_carlo_simulation
- handle_telegram_start
- run_test
- trader_bot_backup_01.py
- run_monte_carlo_simulation
- engine_backtester_backup_01.py
- typing
- deploy.sh
- run_cycle
- enrich_setup_intelligence
- Any
- test_autonomous_and_dual_mode.py
- engine_backtester_gold.py
- detect_setup
- time
- get_crypto_sentiment
- main
- requests
- test_autonomous_dynamic_exit_mss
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
6. `DeltaTestnetBroker` - 28 edges
7. `send_telegram()` - 27 edges
8. `validate_setup_guards()` - 23 edges
9. `BinanceClient` - 22 edges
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

## Communities (41 total, 6 thin omitted)

### Community 0 - "server.py"
Cohesion: 0.20
Nodes (13): approve_paper_trade(), close_delta_position(), emergency_stop_kill_switch(), manual_close_trade(), pause_scanning(), place_order_endpoint(), _bg_telegram_alert(), reject_paper_trade() (+5 more)

### Community 1 - "engine_gold_strategy.py"
Cohesion: 0.17
Nodes (8): calculate_commodity_position(), calculate_ema(), dxy_is_rising(), get_gold_trend(), is_gold_session(), is_high_impact_news_in_30_min(), load_gold_config(), validate_gold_trade_preconditions()

### Community 3 - "telegram_listener_loop"
Cohesion: 0.06
Nodes (28): evaluate_autonomous_dynamic_exit(), generate_market_ai_suggestions_batch(), get_bot_info(), handle_telegram_charts(), handle_telegram_whales(), is_telegram_admin(), scrub(), send_telegram() (+20 more)

### Community 4 - "test_institutional_guards.py"
Cohesion: 0.10
Nodes (10): apply_adaptive_config_to_strategy(), clamp_parameter(), load_adaptive_config(), run_adaptive_self_tuning(), save_adaptive_config(), ConnectionManager, test_adaptive_config_lifecycle(), run_coro() (+2 more)

### Community 5 - "engine_backtester.py"
Cohesion: 0.12
Nodes (13): calculate_atr(), calculate_ema_series(), combine_backtest_stats(), compute_htf_trend(), fetch_historical_candles(), load_symbol_config(), main(), overlap_percent() (+5 more)

### Community 6 - "trader_bot.py"
Cohesion: 0.06
Nodes (12): acquire_bot_pid_lock(), _detect_long(), detect_setup(), is_high_confidence_setup(), _is_pid_running(), is_spam_message(), _kill_pid(), parse_duration_sec() (+4 more)

### Community 7 - "main"
Cohesion: 0.11
Nodes (3): PaperBroker, run_e2e_test(), test_audit_trail_and_net_pnl()

### Community 8 - "test_autonomous_and_dual_mode.py"
Cohesion: 0.08
Nodes (21): calculate_fee_adjusted_breakeven(), check_trade_stage(), generate_exit_plan(), validate_min_rr(), calculate_fee_adjusted_breakeven(), check_anti_tilt_lockout(), check_correlation_risk(), check_flash_crash_circuit_breaker() (+13 more)

### Community 9 - "run_cycle"
Cohesion: 0.17
Nodes (16): build_daily_row(), cloudinary_configured(), dispatch_setup_execution(), enrich_setup_intelligence(), fmt_price(), fmt_ts(), format_ai_insight_text(), format_alert() (+8 more)

### Community 10 - "json"
Cohesion: 0.14
Nodes (3): calculate_delta_quantity(), record_trade_audit(), test_maintenance_guards()

### Community 11 - "BinanceClient"
Cohesion: 0.17
Nodes (6): ask_groq_trading_question(), BinanceClient, BinanceError, generate_daily_bias_screener(), get_daily_levels(), handle_telegram_trading_question()

### Community 12 - "telegram_listener_loop"
Cohesion: 0.06
Nodes (28): ask_groq_trading_question(), generate_market_ai_suggestions_batch(), get_bot_info(), handle_telegram_charts(), handle_telegram_sentiment(), handle_telegram_trading_question(), handle_telegram_whales(), is_telegram_admin() (+20 more)

### Community 13 - "json"
Cohesion: 0.12
Nodes (15): context, dockerfile, driver, options, max-file, max-size, services, trader-bot (+7 more)

### Community 14 - "time"
Cohesion: 0.12
Nodes (15): key, sync, value, services, autoDeploy, buildCommand, env, envVars (+7 more)

### Community 15 - "validate_setup_guards"
Cohesion: 0.14
Nodes (7): test_guards(), compute_trend(), _df_to_trend_candles(), get_htf_trend(), load_symbol_config(), validate_setup_guards(), verify_market_data_freshness()

### Community 16 - "test_production_readiness.py"
Cohesion: 0.18
Nodes (4): run_production_readiness_test(), run_health_check(), update_daemon_heartbeat(), validate_system_prerequisites()

### Community 17 - "record_critical_crash"
Cohesion: 0.33
Nodes (5): record_critical_crash(), setup_exception_hooks(), _sys_excepthook(), _threading_excepthook(), setup_logging()

### Community 18 - "run_monte_carlo_simulation"
Cohesion: 0.19
Nodes (3): RiskBudgetManager, test_correlation_guard_and_weekly_stop(), test_risk_budget_manager_multiplier()

### Community 19 - "handle_telegram_start"
Cohesion: 0.19
Nodes (5): flush_sheet_queue(), handle_telegram_sentiment(), handle_telegram_start(), send_telegram_chat_action(), SheetsLogger

### Community 20 - "run_test"
Cohesion: 0.26
Nodes (3): main(), print_banner(), stream_output()

### Community 21 - "trader_bot_backup_01.py"
Cohesion: 0.07
Nodes (22): acquire_bot_pid_lock(), env_str(), get_execution_mode(), _handle_signal(), is_high_confidence_setup(), _is_pid_running(), is_spam_message(), keep_alive_pinger_loop() (+14 more)

### Community 23 - "engine_backtester_backup_01.py"
Cohesion: 0.13
Nodes (11): calculate_atr(), calculate_ema_series(), combine_backtest_stats(), compute_htf_trend(), fetch_historical_candles(), main(), overlap_percent(), print_report() (+3 more)

### Community 24 - "typing"
Cohesion: 0.20
Nodes (6): calculate_ema(), calculate_ema_series(), get_universal_trend(), get_universal_trend_from_stream(), is_higher_high_structure(), resample_candles_to_timeframe()

### Community 26 - "run_cycle"
Cohesion: 0.12
Nodes (9): BinanceClient, BinanceError, compute_trend(), evaluate_autonomous_dynamic_exit(), generate_daily_bias_screener(), get_daily_levels(), get_htf_trend(), validate_setup_guards() (+1 more)

### Community 27 - "enrich_setup_intelligence"
Cohesion: 0.16
Nodes (17): build_daily_row(), cloudinary_configured(), dispatch_setup_execution(), enrich_setup_intelligence(), fmt_price(), fmt_ts(), format_ai_insight_text(), format_alert() (+9 more)

### Community 28 - "Any"
Cohesion: 0.10
Nodes (14): get_adaptive_config_endpoint(), get_agents_endpoint(), get_delta_positions(), get_delta_status(), get_delta_wallet(), get_market_summary_endpoint(), get_mode_endpoint(), get_orderbook_endpoint() (+6 more)

### Community 29 - "test_autonomous_and_dual_mode.py"
Cohesion: 0.18
Nodes (9): test_closed_positions_normalization(), test_cross_process_state_synchronization(), test_delta_close_position_on_exchange(), test_dual_mode_toggle_state(), test_sheet_headers_specification(), get_execution_mode(), load_state(), save_state() (+1 more)

### Community 30 - "engine_backtester_gold.py"
Cohesion: 0.20
Nodes (7): calculate_atr(), fetch_gold_candles(), main(), print_gold_report(), resample_candles_to_1h(), resample_to_daily(), run_gold_backtest()

### Community 31 - "detect_setup"
Cohesion: 0.25
Nodes (5): _detect_long(), detect_setup(), StrategyConfig, _swing_idx(), zones_overlap()

### Community 32 - "time"
Cohesion: 0.26
Nodes (7): _bg_fetch_market_summary(), _bg_fetch_orderbook(), get_market_summary_data(), get_micro_agents_status(), get_orderbook_data(), get_paper_trades(), websocket_terminal()

### Community 33 - "get_crypto_sentiment"
Cohesion: 0.15
Nodes (7): check_crowded_funding_filter(), check_macro_event_block(), get_crypto_sentiment(), _get_cached_index_html(), get_macro_events(), get_sentiment(), index_dashboard()

### Community 34 - "main"
Cohesion: 0.13
Nodes (9): env_str(), get_sheet_link(), _handle_signal(), keep_alive_pinger_loop(), main(), NetworkCircuitBreaker, paper_position_tracker_loop(), run_test() (+1 more)

### Community 37 - "SheetsLogger"
Cohesion: 0.23
Nodes (4): flush_sheet_queue(), get_sheet_link(), handle_telegram_start(), SheetsLogger

### Community 38 - "record_critical_crash"
Cohesion: 0.33
Nodes (5): record_critical_crash(), setup_exception_hooks(), _sys_excepthook(), _threading_excepthook(), setup_logging()

### Community 39 - "telegram_ban_member"
Cohesion: 0.33
Nodes (3): telegram_ban_member(), telegram_kick_member(), telegram_unban_member()

## Knowledge Gaps
- **6 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `DeltaTestnetBroker` connect `telegram_listener_loop` to `json`, `test_institutional_guards.py`, `trader_bot_backup_01.py`, `trader_bot.py`?**
  _High betweenness centrality (0.099) - this node is a cross-community bridge._
- **Should `telegram_listener_loop` be split into smaller, more focused modules?**
  _Cohesion score 0.08244897959183674 - nodes in this community are weakly interconnected._
- **Why does `PaperBroker` connect `main` to `time`, `trader_bot.py`, `json`, `validate_setup_guards`, `test_production_readiness.py`, `trader_bot_backup_01.py`?**
  _High betweenness centrality (0.043) - this node is a cross-community bridge._
- **Should `telegram_listener_loop` be split into smaller, more focused modules?**
  _Cohesion score 0.061495457721872815 - nodes in this community are weakly interconnected._
- **Why does `RiskBudgetManager` connect `run_monte_carlo_simulation` to `trader_bot.py`, `main`, `test_autonomous_and_dual_mode.py`, `json`, `validate_setup_guards`, `test_production_readiness.py`, `trader_bot_backup_01.py`?**
  _High betweenness centrality (0.024) - this node is a cross-community bridge._
- **Should `test_institutional_guards.py` be split into smaller, more focused modules?**
  _Cohesion score 0.10420168067226891 - nodes in this community are weakly interconnected._
- **Should `engine_backtester.py` be split into smaller, more focused modules?**
  _Cohesion score 0.11965811965811966 - nodes in this community are weakly interconnected._