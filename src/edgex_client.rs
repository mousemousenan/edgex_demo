use crate::types::*;
use anyhow::Result;
use reqwest::Client;
use serde_json::{Value, Map};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use std::collections::BTreeMap;

/// EdgeX API client for private and public endpoints.
pub struct EdgeXClient {
    client: Client,
    base_url: String,
    api_key: String,
    secret_key: String,
    account_id: String,
    public_key_y: String,
}

impl EdgeXClient {
    pub fn new_from_env(testnet: bool) -> Self {
        let base_url = if testnet {
            "https://testnet.edgex.com".to_string()
        } else {
            "https://pro.edgex.exchange".to_string()
        };

        let api_key = std::env::var("EDGEX_API_KEY").expect("EDGEX_API_KEY not set in .env");
        let secret_key = std::env::var("EDGEX_SECRET_KEY").expect("EDGEX_SECRET_KEY not set in .env");
        let account_id = std::env::var("ACCOUNT_ID").expect("ACCOUNT_ID not set in .env");
        let public_key_y = std::env::var("publicKeyYCoordinate").expect("publicKeyYCoordinate not set in .env");

        Self {
            client: Client::new(),
            base_url,
            api_key,
            secret_key,
            account_id,
            public_key_y,
        }
    }

    /// Get current timestamp in milliseconds.
    fn get_timestamp(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }

    /// Convert a JSON value (object or array) to a sorted string for signature.
    /// This matches the Java getValue() logic for signature stringification.
    fn json_to_sorted_string(value: &Value) -> String {
        const EMPTY: &str = "";
        match value {
            Value::Null => EMPTY.to_string(),
            Value::Bool(b) => b.to_string(),
            Value::Number(n) => n.to_string(),
            Value::String(s) => s.clone(),
            Value::Array(arr) => {
                if arr.is_empty() {
                    EMPTY.to_string()
                } else {
                    arr.iter()
                        .map(Self::json_to_sorted_string)
                        .collect::<Vec<_>>()
                        .join("&")
                }
            }
            Value::Object(map) => {
                let mut btree: BTreeMap<&String, String> = BTreeMap::new();
                for (k, v) in map.iter() {
                    btree.insert(k, Self::json_to_sorted_string(v));
                }
                btree
                    .iter()
                    .map(|(k, v)| format!("{}={}", k, v))
                    .collect::<Vec<_>>()
                    .join("&")
            }
        }
    }

    /// Convert a query string (e.g. "a=1&b=2") to a sorted string for signature.
    fn query_to_sorted_string(query: &str) -> String {
        let mut params: Vec<(&str, &str)> = query
            .split('&')
            .filter_map(|kv| {
                let mut split = kv.splitn(2, '=');
                let k = split.next()?;
                let v = split.next().unwrap_or("");
                Some((k, v))
            })
            .collect();
        params.sort_by(|a, b| a.0.cmp(b.0));
        params
            .iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join("&")
    }

    /// Generate the signature string according to EdgeX private API requirements.
    ///
    /// The signature is generated as follows:
    ///   signStr = timestamp + apiKey + accountId + publicKeyYCoordinate + method + path + sorted(query/body)
    ///   If body: sorted(body) is first SHA3-256 hashed, then hex encoded, then appended.
    ///   The final signStr is then signed (see Java code for ECDSA, but here we only hash for now).
    fn generate_signature(
        &self,
        timestamp: u64,
        method: &str,
        path: &str,
        query: Option<&str>,
        body: Option<&Value>,
    ) -> String {
        // Compose the signature content according to new rules
        let mut content = format!(
            "{}{}{}{}{}{}",
            timestamp,
            self.api_key,
            self.account_id,
            self.public_key_y,
            method.to_uppercase(),
            path
        );

        // For GET: use sorted query string; for POST: use sorted body string (SHA3-256 hash)
        if let Some(q) = query {
            let sorted = Self::query_to_sorted_string(q);
            content.push_str(&sorted);
        } else if let Some(b) = body {
            let sorted = Self::json_to_sorted_string(b);
            // Hash the sorted string with SHA3-256, then hex encode, then append
            use sha3::{Digest, Sha3_256};
            let mut hasher = Sha3_256::new();
            hasher.update(sorted.as_bytes());
            let hash = hasher.finalize();
            let hash_hex = hex::encode(hash);
            content.push_str(&hash_hex);
        }

        // NOTE: The Java code then does ECDSA signing on the hash of this string (after ABI encoding).
        // Here, for compatibility, we just return the content string for now.
        // In production, you should implement the ECDSA signing as in the Java code.

        // For now, return the content string (for debug), or hash it if you want to simulate signature.
        // You may want to replace this with actual ECDSA signing.
        content
    }

    /// Helper to add authentication headers according to endpoint requirements.
    /// For private endpoints, always add X-edgeX-Api-Timestamp and X-edgeX-Api-Signature.
    /// For some endpoints, also add X-edgeX-Api-Key (see documentation).
    /// Always add X-edgeX-Api-Account-Id and X-edgeX-Api-PublicKeyYCoordinate for new signature.
    fn add_auth_headers<'a>(
        &'a self,
        req: reqwest::RequestBuilder,
        timestamp: u64,
        signature: &str,
        with_api_key: bool,
    ) -> reqwest::RequestBuilder {
        let req = req
            .header("X-edgeX-Api-Timestamp", timestamp.to_string())
            .header("X-edgeX-Api-Signature", signature)
            .header("X-edgeX-Api-Account-Id", &self.account_id)
            .header("X-edgeX-Api-PublicKeyYCoordinate", &self.public_key_y);
        if with_api_key {
            req.header("X-edgeX-Api-Key", &self.api_key)
        } else {
            req
        }
    }

    pub async fn get_account_info(&self) -> Result<AccountInfo> {
        let timestamp = self.get_timestamp();

        // 构造带有accountId参数的endpoint和query
        let endpoint = "/api/v1/private/account/getAccountAsset".to_string();
        let mut url = format!("{}{}", self.base_url, endpoint);
        let mut query = String::new();
        if !self.account_id.is_empty() {
            query = format!("accountId={}", self.account_id);
            url = format!("{}?{}", url, query);
        }

        // For signature, only path and query string (not full URL)
        let signature = self.generate_signature(
            timestamp,
            "GET",
            &endpoint,
            if query.is_empty() { None } else { Some(&query) },
            None,
        );

        // According to docs, this endpoint requires X-edgeX-Api-Key
        let response = self
            .add_auth_headers(
                self.client.get(&url),
                timestamp,
                &signature,
                true, // with_api_key
            )
            .send()
            .await?;

        let status = response.status();
        let text = response.text().await?;
        log::debug!("get_account_info: http status = {}", status);
        log::debug!("get_account_info: raw response = {}", text);

        let json: Value = serde_json::from_str(&text)?;
        log::debug!("get_account_info: parsed json = {}", json);

        // 解析USDT资产（coinId: 1000）
        let mut balance = 0.0;
        let mut available_balance = 0.0;
        if let Some(data) = json.get("data") {
            log::debug!("get_account_info: data = {}", data);
            if let Some(collateral_assets) = data.get("collateralAssetModelList").and_then(|v| v.as_array()) {
                log::debug!("get_account_info: collateralAssetModelList = {:?}", collateral_assets);
                for asset in collateral_assets {
                    log::debug!("get_account_info: asset = {}", asset);
                    if asset.get("coinId").and_then(|v| v.as_str()) == Some("1000") {
                        log::debug!("get_account_info: found USDT asset = {}", asset);
                        balance = asset.get("totalEquity")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0);
                        available_balance = asset.get("availableAmount")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0);
                        log::info!(
                            "get_account_info: USDT balance = {}, available = {}",
                            balance,
                            available_balance
                        );
                        break;
                    }
                }
            } else {
                log::warn!("get_account_info: collateralAssetModelList not found or not array");
            }
        } else {
            log::warn!("get_account_info: data field not found in response");
        }

        Ok(AccountInfo {
            balance,
            available_balance,
            positions: HashMap::new(),
        })
    }

    /// Query K-Line data using the new EdgeX public endpoint.
    /// 
    /// # Arguments
    /// * `contract_id` - The contract ID as a string (e.g., "10000002" for ETHUSDT).
    /// * `kline_type` - The K-line type (e.g., "HOUR_1", "MIN_1", etc).
    /// * `limit` - Number of records to retrieve (1-1000).
    /// * `price_type` - Price type (e.g., "LAST_PRICE"), optional.
    /// * `filter_begin_time` - Query start time (inclusive, in ms), optional.
    /// * `filter_end_time` - Query end time (exclusive, in ms), optional.
    /// * `offset_data` - Pagination offset, optional.
    pub async fn get_klines(
        &self,
        contract_id: &str,
        kline_type: &str,
        limit: u32,
        price_type: &str,
        filter_begin_time: Option<&str>,
        filter_end_time: Option<&str>,
        offset_data: Option<&str>,
    ) -> Result<Vec<PriceData>> {
        let endpoint = "/api/v1/public/quote/getKline";
        let mut params = vec![
            format!("contractId={}", contract_id),
            format!("klineType={}", kline_type),
            format!("size={}", limit),
            format!("priceType={}", price_type),
        ];
        if let Some(begin) = filter_begin_time {
            params.push(format!("filterBeginKlineTimeInclusive={}", begin));
        }
        if let Some(end) = filter_end_time {
            params.push(format!("filterEndKlineTimeExclusive={}", end));
        }
        if let Some(offset) = offset_data {
            if !offset.is_empty() {
                params.push(format!("offsetData={}", offset));
            }
        }
        let query = params.join("&");
        let url = format!("{}{}?{}", self.base_url, endpoint, query);
      
        // Public endpoint, no signature or API key required
        let response = self
            .client
            .get(&url)
            .send()
            .await?;

        let text = response.text().await?;
       

        let json: Value = serde_json::from_str(&text)?;
 

        let mut klines = Vec::new();
        if let Some(data) = json.get("data") {
            if let Some(data_list) = data.get("dataList").and_then(|v| v.as_array()) {
                for item in data_list {
                    let price_data = PriceData {
                        timestamp: item.get("klineTime")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<i64>().ok())
                            .unwrap_or(0),
                        open: item.get("open")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0),
                        high: item.get("high")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0),
                        low: item.get("low")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0),
                        close: item.get("close")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0),
                        volume: item.get("size")
                            .and_then(|v| v.as_str())
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0),
                    };
                    klines.push(price_data);
                }
            }
        }

        Ok(klines)
    }

    pub async fn place_order(&self, order: &Order) -> Result<Value> {
        let timestamp = self.get_timestamp();
        let endpoint = "/api/v1/order";
        let url = format!("{}{}", self.base_url, endpoint);

        // Use serde_json::Map<String, Value> for the body
        let mut body: Map<String, Value> = Map::new();
        body.insert("symbol".to_string(), Value::String(order.symbol.clone()));
        body.insert(
            "side".to_string(),
            Value::String(match order.side {
                OrderSide::Buy => "BUY".to_string(),
                OrderSide::Sell => "SELL".to_string(),
            }),
        );
        body.insert(
            "type".to_string(),
            Value::String(match order.order_type {
                OrderType::Market => "MARKET".to_string(),
                OrderType::Limit => "LIMIT".to_string(),
            }),
        );
        body.insert("quantity".to_string(), Value::String(order.quantity.to_string()));
        if let Some(price) = order.price {
            body.insert("price".to_string(), Value::String(price.to_string()));
        }
        body.insert("leverage".to_string(), Value::String(order.leverage.to_string()));

        let body_value = Value::Object(body.clone());
        let body_json = serde_json::to_string(&body_value)?;

        // For signature, use sorted body string (SHA3-256 hash)
        let signature = self.generate_signature(
            timestamp,
            "POST",
            endpoint,
            None,
            Some(&body_value),
        );

        // According to docs, this endpoint requires X-edgeX-Api-Key
        let response = self
            .add_auth_headers(
                self.client.post(&url)
                    .header("Content-Type", "application/json")
                    .body(body_json),
                timestamp,
                &signature,
                true, // with_api_key
            )
            .send()
            .await?;

        let result: Value = response.json().await?;
        Ok(result)
    }

    pub async fn set_leverage(&self, symbol: &str, leverage: u32) -> Result<Value> {
        let timestamp = self.get_timestamp();
        let endpoint = "/api/v1/leverage";
        let url = format!("{}{}", self.base_url, endpoint);

        // Use serde_json::Map<String, Value> for the body
        let mut body: Map<String, Value> = Map::new();
        body.insert("symbol".to_string(), Value::String(symbol.to_string()));
        body.insert("leverage".to_string(), Value::String(leverage.to_string()));

        let body_value = Value::Object(body.clone());
        let body_json = serde_json::to_string(&body_value)?;

        // For signature, use sorted body string (SHA3-256 hash)
        let signature = self.generate_signature(
            timestamp,
            "POST",
            endpoint,
            None,
            Some(&body_value),
        );

        // According to docs, this endpoint requires X-edgeX-Api-Key
        let response = self
            .add_auth_headers(
                self.client.post(&url)
                    .header("Content-Type", "application/json")
                    .body(body_json),
                timestamp,
                &signature,
                true, // with_api_key
            )
            .send()
            .await?;

        let result: Value = response.json().await?;
        Ok(result)
    }
}
