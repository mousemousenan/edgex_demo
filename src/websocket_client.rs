use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use url::Url;

pub struct EdgeXWebSocketClient {
    base_url: String,
    api_key: String,
    secret_key: String,
    is_connected: bool,
}

impl EdgeXWebSocketClient {
    pub fn new(api_key: String, secret_key: String, testnet: bool) -> Self {
        let base_url = if testnet {
            "wss://testnet.edgex.com/ws".to_string()
        } else {
            "wss://quote.edgex.exchange/api/v1/public/ws".to_string()
        };

        Self {
            base_url,
            api_key,
            secret_key,
            is_connected: false,
        }
    }

    pub async fn connect(&mut self) -> Result<WebSocketConnection> {
        let url = Url::parse(&self.base_url)?;
        
        match connect_async(url).await {
            Ok((ws_stream, _response)) => {
                log::info!("WebSocket连接成功");
                let (mut write, read) = ws_stream.split();
                
                // 公共WebSocket不需要认证，直接返回连接
                self.is_connected = true;
                
                Ok(WebSocketConnection {
                    write: Arc::new(Mutex::new(write)),
                    read: Arc::new(Mutex::new(read)),
                })
            }
            Err(e) => {
                log::error!("WebSocket连接失败: {}", e);
                Err(e.into())
            }
        }
    }

    pub async fn subscribe_ticker(&self, connection: &WebSocketConnection, symbols: &[String]) -> Result<()> {
        let mut write = connection.write.lock().await;

        // 合约ID映射表
        fn symbol_to_contract_id(symbol: &str) -> Option<&'static str> {
            match symbol {
                "BTCUSDT" => Some("10000001"),
                "ETHUSDT" => Some("10000002"),
                _ => None,
            }
        }

        for symbol in symbols {
            if let Some(contract_id) = symbol_to_contract_id(symbol) {
                let subscribe_message = serde_json::json!({
                    "type": "subscribe",
                    "channel": format!("ticker.{}", contract_id)
                });

                write.send(Message::Text(subscribe_message.to_string())).await?;
                log::info!("訂閱 {} (contractId: {}) 的ticker數據", symbol, contract_id);
            } else {
                log::warn!("不支持的symbol: {}，未订阅ticker数据", symbol);
            }
        }

        Ok(())
    }

    /// 订阅深度数据（order book），根据官方文档，需指定合约ID和深度级别
    /// 默认订阅15档深度（可根据需要调整为"200"）
    pub async fn subscribe_depth(&self, connection: &WebSocketConnection, symbols: &[String], depth: &str) -> Result<()> {
        let mut write = connection.write.lock().await;

        // 合约ID映射表
        fn symbol_to_contract_id(symbol: &str) -> Option<&'static str> {
            match symbol {
                "BTCUSDT" => Some("10000001"),
                "ETHUSDT" => Some("10000002"),
                _ => None,
            }
        }

        for symbol in symbols {
            if let Some(contract_id) = symbol_to_contract_id(symbol) {
                let channel = format!("depth.{}.{}", contract_id, depth);
                let subscribe_message = serde_json::json!({
                    "type": "subscribe",
                    "channel": channel
                });

                write.send(Message::Text(subscribe_message.to_string())).await?;
                log::info!("訂閱 {} (contractId: {}) 的深度數據, depth: {}", symbol, contract_id, depth);
            } else {
                log::warn!("不支持的symbol: {}，未订阅深度数据", symbol);
            }
        }

        Ok(())
    }

    pub async fn subscribe_kline(&self, connection: &WebSocketConnection, symbols: &[String], interval: &str) -> Result<()> {
        let mut write = connection.write.lock().await;

        // 合约ID映射表
        fn symbol_to_contract_id(symbol: &str) -> Option<&'static str> {
            match symbol {
                "BTCUSDT" => Some("10000001"),
                "ETHUSDT" => Some("10000002"),
                _ => None,
            }
        }

        for symbol in symbols {
            // 根据官方文档格式：kline.{priceType}.{contractId}.{interval}
            let interval_mapping = match interval {
                "1m" => "MINUTE_1",
                "5m" => "MINUTE_5",
                "15m" => "MINUTE_15",
                "30m" => "MINUTE_30",
                "1h" => "HOUR_1",
                "2h" => "HOUR_2",
                "4h" => "HOUR_4",
                "6h" => "HOUR_6",
                "8h" => "HOUR_8",
                "12h" => "HOUR_12",
                "1d" => "DAY_1",
                "1w" => "WEEK_1",
                "1M" => "MONTH_1",
                _ => "MINUTE_1", // 默认1分钟
            };

            if let Some(contract_id) = symbol_to_contract_id(symbol) {
                let subscribe_message = serde_json::json!({
                    "type": "subscribe",
                    "channel": format!("kline.LAST_PRICE.{}.{}", contract_id, interval_mapping)
                });

                write.send(Message::Text(subscribe_message.to_string())).await?;
                log::info!("訂閱 {} (contractId: {}) 的K線數據，間隔: {}", symbol, contract_id, interval);
            } else {
                log::warn!("不支持的symbol: {}，未订阅K线数据", symbol);
            }
        }

        Ok(())
    }
}

use futures_util::stream::SplitSink;
use futures_util::stream::SplitStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::MaybeTlsStream;
use tokio::net::TcpStream;

pub struct WebSocketConnection {
    pub write: Arc<Mutex<SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>>>,
    pub read: Arc<Mutex<SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>>>,
}

pub struct WebSocketMessageHandler {
    connection: WebSocketConnection,
}

impl WebSocketMessageHandler {
    pub fn new(connection: WebSocketConnection) -> Self {
        Self { connection }
    }

    pub async fn start_listening(&mut self) -> Result<()> {
        let mut read = self.connection.read.lock().await;
        
        while let Some(message) = read.next().await {
            match message {
                Ok(Message::Text(text)) => {
                    if let Ok(json) = serde_json::from_str::<Value>(&text) {
                        self.handle_message(&json).await?;
                    } else {
                        log::warn!("无法解析JSON消息: {}", text);
                    }
                }
                Ok(Message::Ping(data)) => {
                    // 回應Ping消息
                    let mut write = self.connection.write.lock().await;
                    write.send(Message::Pong(data)).await?;
                }
                Ok(Message::Close(_)) => {
                    log::info!("WebSocket連接關閉");
                    break;
                }
                Err(e) => {
                    log::error!("WebSocket錯誤: {}", e);
                    break;
                }
                _ => {}
            }
        }
        
        Ok(())
    }

    async fn handle_message(&self, message: &Value) -> Result<()> {
        // 处理ping消息
        if let Some(msg_type) = message.get("type").and_then(|t| t.as_str()) {
            if msg_type == "ping" {
                return Ok(());
            }
        }
        
        // 处理EdgeX格式的消息
        if let Some(channel) = message.get("channel").and_then(|c| c.as_str()) {
            if channel.starts_with("ticker.") {
                self.handle_ticker_message(message).await?;
            } else if channel.starts_with("kline.") {
                self.handle_kline_message(message).await?;
            } else if channel.starts_with("depth.") {
                self.handle_depth_message(message).await?;
            } else {
                // 静默处理未知频道
            }
        }
        
        // 处理订阅确认消息
        if let Some(stream) = message.get("stream").and_then(|s| s.as_str()) {
            if stream.contains("@ticker") {
                self.handle_ticker_message(message).await?;
            } else if stream.contains("@depth") {
                self.handle_depth_message(message).await?;
            } else if stream.contains("@kline") {
                self.handle_kline_message(message).await?;
            }
        }
        
        Ok(())
    }

    async fn handle_ticker_message(&self, message: &Value) -> Result<()> {
        // 处理EdgeX官方格式的数据
        if let Some(content) = message.get("content") {
            if let Some(data_array) = content.get("data").and_then(|d| d.as_array()) {
                for data_item in data_array {
                    if let (Some(_contract_id), Some(_last_price)) = (
                        data_item.get("contractId").and_then(|s| s.as_str()),
                        data_item.get("lastPrice").and_then(|p| p.as_str().and_then(|s| s.parse::<f64>().ok())),
                    ) {
                        // 不再打印最新價格
                    }
                }
                return Ok(());
            }
        }
        
        // 处理其他格式的数据
        if let Some(data) = message.get("data") {
            if let (Some(_symbol), Some(_last_price)) = (
                data.get("s").and_then(|s| s.as_str()),
                data.get("c").and_then(|p| p.as_str().and_then(|s| s.parse::<f64>().ok())),
            ) {
                // 不再打印最新價格
                return Ok(());
            }
        }
        
        // 处理传统格式
        if let (Some(_symbol), Some(_last_price)) = (
            message.get("symbol").and_then(|s| s.as_str()),
            message.get("last_price").and_then(|p| p.as_f64()),
        ) {
            // 不再打印最新價格
        }
        Ok(())
    }

    async fn handle_depth_message(&self, message: &Value) -> Result<()> {
        // 深度数据更新，用于分析市场深度和计算支撑阻力位
        // 暂时静默处理，避免日志过多
        Ok(())
    }

    async fn handle_kline_message(&self, message: &Value) -> Result<()> {
        // 处理EdgeX官方格式的K线数据
        if let Some(content) = message.get("content") {
            if let Some(data_array) = content.get("data").and_then(|d| d.as_array()) {
                for data_item in data_array {
                    if let (Some(_contract_id), Some(_close_price)) = (
                        data_item.get("contractId").and_then(|s| s.as_str()),
                        data_item.get("close").and_then(|p| p.as_str().and_then(|s| s.parse::<f64>().ok())),
                    ) {
                        // 不再打印K線數據更新
                    }
                }
                return Ok(());
            }
        }
        
        // 处理其他格式的K线数据
        // 暂时静默处理，避免日志过多
        Ok(())
    }
}

pub struct RealTimePriceStream {
    ws_client: EdgeXWebSocketClient,
    symbols: Vec<String>,
}

impl RealTimePriceStream {
    pub fn new(api_key: String, secret_key: String, testnet: bool, symbols: Vec<String>) -> Self {
        let ws_client = EdgeXWebSocketClient::new(api_key, secret_key, testnet);
        Self { ws_client, symbols }
    }

    pub async fn start_stream(&mut self) -> Result<()> {
        log::info!("啟動實時價格流");
        
        // 連接WebSocket
        let connection = self.ws_client.connect().await?;
        
        // 等待连接稳定
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
        
        // 訂閱數據
        if let Err(e) = self.ws_client.subscribe_ticker(&connection, &self.symbols).await {
            log::error!("订阅ticker失败: {}", e);
        }
        
        if let Err(e) = self.ws_client.subscribe_depth(&connection, &self.symbols, "15").await {
            log::error!("订阅depth失败: {}", e);
        }
        
        if let Err(e) = self.ws_client.subscribe_kline(&connection, &self.symbols, "1m").await {
            log::error!("订阅kline失败: {}", e);
        }
        
        // 啟動消息處理
        let mut handler = WebSocketMessageHandler::new(connection);
        handler.start_listening().await?;
        
        Ok(())
    }
}
