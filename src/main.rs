mod types;
mod edgex_client;
mod strategy;
mod monitor;
mod websocket_client;

use crate::edgex_client::EdgeXClient;
use crate::strategy::HighFrequencyStrategy;
use crate::monitor::PerformanceMonitor;
use crate::websocket_client::RealTimePriceStream;
use crate::types::Config;
use anyhow::Result;
use std::sync::Arc;
use tokio::sync::Mutex;

#[tokio::main]
async fn main() -> Result<()> {
    // 加载 .env 文件
    dotenv::dotenv().ok();
    
    // 初始化日志
    env_logger::Builder::from_default_env()
        .filter_level(log::LevelFilter::Debug)
        .init();
    
    // 配置参数
    let api_key = std::env::var("EDGEX_API_KEY").expect("EDGEX_API_KEY must be set");
    let secret_key = std::env::var("EDGEX_SECRET_KEY").expect("EDGEX_SECRET_KEY must be set");
    
    // 输出API密钥信息（用于调试）
    log::info!("API Key: {}", api_key);
    log::info!("Secret Key: {}", secret_key);
    
    let config = Config {
        api_key: api_key.clone(),
        secret_key: secret_key.clone(),
        initial_balance: 50.0,
        target_volatility: 0.005,      // 0.5%波动率目标
        base_position_size: 0.1,     // 基础仓位比例0.1%
        max_trades_per_day: 200,       // 每日最大交易次数
        min_trade_interval: 5,         // 最小交易间隔5秒
        max_trade_interval: 60,        // 最大交易间隔60秒
        stop_loss_pct: 0.002,          // 止损0.2%
        take_profit_pct: 0.002,        // 止盈0.2%
        symbols: vec!["BTCUSDT".to_string()],
        timeframe: "1m".to_string(),
    };

    // 创建EdgeX客户端
    let client = EdgeXClient::new_from_env(false); // 生产环境

    // 创建策略实例
    let strategy = HighFrequencyStrategy::new(client, config.clone());
    let strategy = Arc::new(Mutex::new(strategy));

    // 启动WebSocket实时价格流
    let mut price_stream = RealTimePriceStream::new(
        api_key.clone(),
        secret_key.clone(),
        false, // 生产环境
        config.symbols.clone(),
    );
    
    let _price_stream_task = tokio::spawn(async move {
        log::info!("启动WebSocket任务...");
        if let Err(e) = price_stream.start_stream().await {
            log::error!("WebSocket流错误: {}", e);
        }
    });

    // 启动性能监控
    log::info!("启动性能监控...");
    let monitor = PerformanceMonitor::new(Arc::clone(&strategy));
    let monitor_task = tokio::spawn(async move {
        monitor.start_monitoring().await;
    });

    // 运行策略
    log::info!("启动交易策略...");
    let strategy_clone = Arc::clone(&strategy);
    let _strategy_task = tokio::spawn(async move {
        let mut strategy = strategy_clone.lock().await;
        if let Err(e) = strategy.run().await {
            log::error!("策略运行错误: {}", e);
        }
    });

    // 等待所有任务启动
    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
    log::info!("所有任务已启动，程序运行中...");

    // 等待Ctrl+C信号
    tokio::signal::ctrl_c().await?;
    log::info!("收到停止信号，退出程序");

    Ok(())
}
