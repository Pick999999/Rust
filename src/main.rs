// Cargo.toml dependencies:
// [dependencies]
// chrono = "0.4"
// crossbeam = "0.8"
// ctrlc = "3.4"
// tokio = { version = "1", features = ["full"] }
// tokio-tungstenite = { version = "0.21", features = ["native-tls"] }
// serde = { version = "1.0", features = ["derive"] }
// serde_json = "1.0"
// futures-util = "0.3"
// native-tls = "0.2"
// indicator_math = "0.4.0"

use chrono::{Local, Duration, Timelike};
use crossbeam::channel::{unbounded, Sender, Receiver};
use std::sync::{Arc, atomic::{AtomicBool, AtomicI64, Ordering}};
use std::thread;
use std::time::Duration as StdDuration;
use std::io::{self, Write};
use serde::Deserialize;
use serde_json::json;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage, WebSocketStream, MaybeTlsStream};
use futures_util::{StreamExt, SinkExt, stream::SplitSink, stream::SplitStream};
use tokio::net::TcpStream;
use indicator_math::{hma, analyze_ema, Candle as IndicatorCandle};

#[derive(Debug, Clone)]
enum Message {
    FetchCandles(String, u32),
    Stop,
}

#[derive(Debug, Deserialize)]
struct DerivResponse {
    #[serde(default)]
    candles: Option<Vec<Candle>>,
    #[serde(default)]
    error: Option<DerivError>,
    #[serde(default)]
    msg_type: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
struct Candle {
    close: f64,
    high: f64,
    low: f64,
    open: f64,
    epoch: i64,
}

#[derive(Debug, Deserialize)]
struct DerivError {
    code: String,
    message: String,
}

#[derive(Debug, Deserialize)]
struct TimeResponse {
    #[serde(default)]
    time: Option<i64>,
    #[serde(default)]
    error: Option<DerivError>,
}

#[derive(Debug, Deserialize)]
struct ProposalResponse {
    #[serde(default)]
    proposal: Option<Proposal>,
    #[serde(default)]
    error: Option<DerivError>,
}

#[derive(Debug, Deserialize)]
struct Proposal {
    id: String,
    ask_price: f64,
    payout: f64,
}

#[derive(Debug, Deserialize)]
struct BuyResponse {
    #[serde(default)]
    buy: Option<BuyContract>,
    #[serde(default)]
    error: Option<DerivError>,
}

#[derive(Debug, Deserialize)]
struct BuyContract {
    contract_id: u64,
    buy_price: f64,
    payout: f64,
}

#[derive(Debug, Deserialize)]
struct PortfolioResponse {
    #[serde(default)]
    proposal_open_contract: Option<ContractStatus>,
    #[serde(default)]
    error: Option<DerivError>,
}

#[derive(Debug, Deserialize)]
struct ContractStatus {
    contract_id: u64,
    is_sold: u8,
    profit: f64,
    sell_price: Option<f64>,
    buy_price: f64,
}

#[derive(Debug, Clone)]
struct TradeResult {
    contract_id: u64,
    contract_type: String,
    stake: f64,
    payout: f64,
    profit: f64,
    success: bool,
}

type WsWrite = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, WsMessage>;
type WsRead = SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>;

struct DerivWebSocket {
    write: Option<WsWrite>,
    read: Option<WsRead>,
    is_connected: bool,
    connection_count: u32,
    api_token: String,
    time_offset: Arc<AtomicI64>,  // Offset in milliseconds
}

impl DerivWebSocket {
    fn new(api_token: String, time_offset: Arc<AtomicI64>) -> Self {
        DerivWebSocket {
            write: None,
            read: None,
            is_connected: false,
            connection_count: 0,
            api_token,
            time_offset,
        }
    }

    async fn sync_time(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        println!("[TIME SYNC] Requesting server time from Deriv...");
        
        let time_request = json!({
            "time": 1
        });

        let response_text = self.send_json_request(time_request).await?;
        let time_response: TimeResponse = serde_json::from_str(&response_text)?;

        if let Some(error) = time_response.error {
            return Err(format!("Time sync error: {} - {}", error.code, error.message).into());
        }

        if let Some(server_time) = time_response.time {
            let local_time = Local::now().timestamp();
            let offset = server_time - local_time;
            
            self.time_offset.store(offset, Ordering::Relaxed);
            
            println!("[TIME SYNC] Success!");
            println!("[TIME SYNC] Server time: {}", server_time);
            println!("[TIME SYNC] Local time: {}", local_time);
            println!("[TIME SYNC] Offset: {} seconds", offset);
            
            Ok(())
        } else {
            Err("No time data in response".into())
        }
    }

    fn get_synced_time(&self) -> i64 {
        let local_time = Local::now().timestamp();
        let offset = self.time_offset.load(Ordering::Relaxed);
        local_time + offset
    }

    async fn connect(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let deriv_url = "wss://ws.derivws.com/websockets/v3?app_id=1089";
        
        println!("[WS] Connecting to Deriv WebSocket...");
        
        let connect_future = connect_async(deriv_url);
        let timeout_duration = tokio::time::Duration::from_secs(10);
        
        let (ws_stream, _) = match tokio::time::timeout(timeout_duration, connect_future).await {
            Ok(result) => result?,
            Err(_) => return Err("Connection timeout (10 seconds)".into()),
        };
        
        self.connection_count += 1;
        println!("[WS] Connected successfully! (attempt #{})", self.connection_count);
        
        let (write, read) = ws_stream.split();
        self.write = Some(write);
        self.read = Some(read);
        self.is_connected = true;
        
        // Sync time with Deriv server
        if let Err(e) = self.sync_time().await {
            println!("[WARNING] Time sync failed: {}", e);
            println!("[WARNING] Using local time");
        }
        
        // Authorize with API token
        if !self.api_token.is_empty() {
            println!("[WS] Authorizing with API token...");
            let auth_request = json!({
                "authorize": self.api_token
            });
            
            match self.send_json_request(auth_request).await {
                Ok(response) => {
                    println!("[WS] Authorization successful!");
                    println!("[WS] Response: {}", response);
                }
                Err(e) => {
                    println!("[WARNING] Authorization failed: {}", e);
                    println!("[WARNING] Trading may not work without valid token");
                }
            }
        }
        
        Ok(())
    }

    async fn reconnect(&mut self, max_retries: u32) -> Result<(), Box<dyn std::error::Error>> {
        println!("[WS] Reconnecting...");
        self.is_connected = false;
        
        for attempt in 1..=max_retries {
            match self.connect().await {
                Ok(_) => {
                    println!("[SUCCESS] Reconnected on attempt #{}", attempt);
                    return Ok(());
                }
                Err(e) => {
                    if attempt >= max_retries {
                        println!("[FAILED] Reconnect failed after {} attempts", max_retries);
                        return Err(e);
                    }
                    println!("[RETRY] Attempt #{} failed: {} - waiting 3 seconds...", attempt, e);
                    tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
                }
            }
        }
        
        Err("Reconnect failed".into())
    }

    async fn fetch_candles(&mut self, symbol: &str, count: u32) -> Result<Vec<Candle>, Box<dyn std::error::Error>> {
        if !self.is_connected {
            return Err("WebSocket not connected".into());
        }

        let request = json!({
            "ticks_history": symbol,
            "adjust_start_time": 1,
            "count": count,
            "end": "latest",
            "start": 1,
            "style": "candles",
            "granularity": 60
        });

        if let Some(ref mut write) = self.write {
            match write.send(WsMessage::Text(request.to_string())).await {
                Ok(_) => println!("[WS] Request sent: {}", symbol),
                Err(e) => {
                    self.is_connected = false;
                    return Err(format!("Failed to send request: {}", e).into());
                }
            }
        } else {
            return Err("Write stream not available".into());
        }

        if let Some(ref mut read) = self.read {
            let timeout_duration = tokio::time::Duration::from_secs(15);
            let start_time = tokio::time::Instant::now();
            
            loop {
                if start_time.elapsed() > timeout_duration {
                    return Err("Read timeout (15 seconds)".into());
                }
                
                let remaining_time = timeout_duration - start_time.elapsed();
                
                match tokio::time::timeout(remaining_time, read.next()).await {
                    Ok(Some(msg)) => {
                        match msg {
                            Ok(WsMessage::Text(text)) => {
                                let response: DerivResponse = serde_json::from_str(&text)?;
                                
                                if let Some(error) = response.error {
                                    return Err(format!("Deriv API Error: {} - {}", error.code, error.message).into());
                                }
                                
                                if let Some(candles) = response.candles {
                                    println!("[WS] Received {} candles", candles.len());
                                    return Ok(candles);
                                }
                                continue;
                            }
                            Ok(WsMessage::Close(_)) => {
                                self.is_connected = false;
                                return Err("Connection closed by server".into());
                            }
                            Ok(WsMessage::Ping(data)) => {
                                if let Some(ref mut write) = self.write {
                                    let _ = write.send(WsMessage::Pong(data)).await;
                                }
                                println!("[WS] Received Ping - sent Pong");
                                continue;
                            }
                            Ok(WsMessage::Pong(_)) => {
                                println!("[WS] Received Pong");
                                continue;
                            }
                            Err(e) => {
                                self.is_connected = false;
                                return Err(format!("WebSocket error: {}", e).into());
                            }
                            _ => {
                                println!("[WS] Received other message type");
                                continue;
                            }
                        }
                    }
                    Ok(None) => {
                        self.is_connected = false;
                        return Err("Connection closed".into());
                    }
                    Err(_) => {
                        return Err("Read timeout (15 seconds)".into());
                    }
                }
            }
        }

        Err("Read stream not available".into())
    }

    async fn ping(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        if let Some(ref mut write) = self.write {
            write.send(WsMessage::Ping(vec![])).await?;
            println!("[WS] Ping sent");
            Ok(())
        } else {
            Err("Write stream not available".into())
        }
    }

    async fn send_json_request(&mut self, request: serde_json::Value) -> Result<String, Box<dyn std::error::Error>> {
        if !self.is_connected {
            return Err("WebSocket not connected".into());
        }

        if let Some(ref mut write) = self.write {
            write.send(WsMessage::Text(request.to_string())).await?;
        } else {
            return Err("Write stream not available".into());
        }

        if let Some(ref mut read) = self.read {
            let timeout_duration = tokio::time::Duration::from_secs(10);
            
            match tokio::time::timeout(timeout_duration, read.next()).await {
                Ok(Some(msg)) => {
                    match msg {
                        Ok(WsMessage::Text(text)) => Ok(text),
                        Ok(WsMessage::Close(_)) => {
                            self.is_connected = false;
                            Err("Connection closed by server".into())
                        }
                        Err(e) => {
                            self.is_connected = false;
                            Err(format!("WebSocket error: {}", e).into())
                        }
                        _ => Err("Unexpected message type".into()),
                    }
                }
                Ok(None) => {
                    self.is_connected = false;
                    Err("Connection closed".into())
                }
                Err(_) => Err("Request timeout".into()),
            }
        } else {
            Err("Read stream not available".into())
        }
    }
}

// ============================================
// Trading Functions
// ============================================

async fn execute_trade(
    ws: &mut DerivWebSocket,
    signal: &str,
    stake: f64,
    duration: u32,
) -> Result<TradeResult, Box<dyn std::error::Error>> {
    
    let contract_type = match signal {
        "ShortAbove" => "CALL",
        "LongAbove" => "PUT",
        _ => return Err("Invalid signal - IDLE".into()),
    };

    println!("\n{}", "=".repeat(60));
    println!("[TRADE] Executing {} trade", contract_type);
    println!("[TRADE] Stake: ${:.2} | Duration: {} minute(s)", stake, duration);
    println!("{}", "=".repeat(60));

    // Step 1: Get proposal
    let proposal_request = json!({
        "proposal": 1,
        "amount": stake,
        "basis": "stake",
        "contract_type": contract_type,
        "currency": "USD",
        "duration": duration,
        "duration_unit": "m",
        "symbol": "R_100"
    });

    println!("[TRADE] Requesting proposal...");
    let proposal_text = ws.send_json_request(proposal_request).await?;
    let proposal_response: ProposalResponse = serde_json::from_str(&proposal_text)?;

    if let Some(error) = proposal_response.error {
        return Err(format!("Proposal error: {} - {}", error.code, error.message).into());
    }

    let proposal = proposal_response.proposal
        .ok_or("No proposal data")?;

    println!("[TRADE] Proposal ID: {}", proposal.id);
    println!("[TRADE] Ask Price: ${:.2}", proposal.ask_price);
    println!("[TRADE] Potential Payout: ${:.2}", proposal.payout);

    // Step 2: Buy contract
    let buy_request = json!({
        "buy": proposal.id,
        "price": stake
    });

    println!("[TRADE] Buying contract...");
    let buy_text = ws.send_json_request(buy_request).await?;
    let buy_response: BuyResponse = serde_json::from_str(&buy_text)?;

    if let Some(error) = buy_response.error {
        return Err(format!("Buy error: {} - {}", error.code, error.message).into());
    }

    let buy_contract = buy_response.buy
        .ok_or("No buy data")?;

    println!("[TRADE] Contract bought!");
    println!("[TRADE] Contract ID: {}", buy_contract.contract_id);
    println!("[TRADE] Buy Price: ${:.2}", buy_contract.buy_price);
    println!("[TRADE] Payout: ${:.2}", buy_contract.payout);

    // Step 3: Monitor contract
    println!("[TRADE] Waiting for contract to close ({}m)...", duration);
    
    let wait_duration = tokio::time::Duration::from_secs((duration as u64 * 60) + 5);
    tokio::time::sleep(wait_duration).await;

    // Step 4: Check result
    let status_request = json!({
        "proposal_open_contract": 1,
        "contract_id": buy_contract.contract_id
    });

    println!("[TRADE] Checking contract status...");
    let status_text = ws.send_json_request(status_request).await?;
    let status_response: PortfolioResponse = serde_json::from_str(&status_text)?;

    if let Some(error) = status_response.error {
        return Err(format!("Status error: {} - {}", error.code, error.message).into());
    }

    let contract_status = status_response.proposal_open_contract
        .ok_or("No contract status")?;

    let profit = contract_status.profit;
    let success = profit > 0.0;

    println!("\n{}", "=".repeat(60));
    println!("[RESULT] Contract ID: {}", contract_status.contract_id);
    println!("[RESULT] Buy Price: ${:.2}", contract_status.buy_price);
    println!("[RESULT] Sell Price: ${:.2}", contract_status.sell_price.unwrap_or(0.0));
    println!("[RESULT] Profit/Loss: ${:.2}", profit);
    println!("[RESULT] Status: {}", if success { "WIN" } else { "LOSS" });
    println!("{}", "=".repeat(60));

    Ok(TradeResult {
        contract_id: buy_contract.contract_id,
        contract_type: contract_type.to_string(),
        stake: buy_contract.buy_price,
        payout: buy_contract.payout,
        profit,
        success,
    })
}

fn display_candles(candles: &[Candle]) {
    println!("\n{}", "=".repeat(80));
    println!("                           CANDLE HISTORY");
    println!("{}", "=".repeat(80));
    println!("{:<20} {:<12} {:<12} {:<12} {:<12}", "Time", "Open", "High", "Low", "Close");
    println!("{}", "-".repeat(80));
    
    for candle in candles.iter().rev().take(10).rev() {
        let time = chrono::DateTime::from_timestamp(candle.epoch, 0)
            .unwrap_or_default()
            .format("%Y-%m-%d %H:%M");
        
        let change = candle.close - candle.open;
        let change_symbol = if change >= 0.0 { "^" } else { "v" };
        
        println!(
            "{:<20} {:<12.5} {:<12.5} {:<12.5} {:<12.5} {} {:.5}",
            time, candle.open, candle.high, candle.low, candle.close, 
            change_symbol, change.abs()
        );
    }
    
    println!("{}", "=".repeat(80));
    
    if let (Some(first), Some(last)) = (candles.first(), candles.last()) {
        let total_change = last.close - first.open;
        let change_percent = (total_change / first.open) * 100.0;
        
        println!("\n[STATS] Total Change: {:.5} ({:.2}%)", total_change, change_percent);
        
        let highest = candles.iter().map(|c| c.high).fold(f64::NEG_INFINITY, f64::max);
        let lowest = candles.iter().map(|c| c.low).fold(f64::INFINITY, f64::min);
        
        println!("[STATS] Highest: {:.5}", highest);
        println!("[STATS] Lowest: {:.5}", lowest);
        println!("[STATS] Range: {:.5}", highest - lowest);
    }
    
    println!();
}

fn analyze_candles_with_indicators(candles: &[Candle]) -> Option<String> {
    println!("\n{}", "=".repeat(80));
    println!("                     TECHNICAL ANALYSIS");
    println!("{}", "=".repeat(80));
    
    let hma_period = 9;
    println!("\n[INDICATOR] Calculating HMA (Hull Moving Average) period = {}", hma_period);
    
    let indicator_candles: Vec<IndicatorCandle> = candles.iter().map(|c| {
        IndicatorCandle {
            time: c.epoch as u64,
            open: c.open,
            high: c.high,
            low: c.low,
            close: c.close,
        }
    }).collect();
    
    let hma_values = hma(&indicator_candles, hma_period);
    
    if !hma_values.is_empty() && hma_values.len() >= 2 {
        let latest_hma = hma_values[hma_values.len() - 1].value;
        let prev_hma = hma_values[hma_values.len() - 2].value;
        
        let trend = if latest_hma > prev_hma {
            "BULLISH (Uptrend)"
        } else if latest_hma < prev_hma {
            "BEARISH (Downtrend)"
        } else {
            "SIDEWAYS"
        };
        
        println!("[HMA TREND] {}", trend);
        println!("[HMA] Current: {:.5}, Previous: {:.5}", latest_hma, prev_hma);
    }
    
    let ema_short_period = 9;
    let ema_long_period = 21;
    
    println!("\n[INDICATOR] Calculating EMA Short = {}, Long = {}", ema_short_period, ema_long_period);
    
    let analysis_results = analyze_ema(&indicator_candles, ema_short_period, ema_long_period);
    
    if !analysis_results.is_empty() {
        let latest_analysis = &analysis_results[analysis_results.len() - 1];
        
        let html_output = generate_analysis_html(latest_analysis);
        
        let filename = format!("analysis_{}.html", chrono::Local::now().format("%Y%m%d_%H%M%S"));
        match std::fs::write(&filename, &html_output) {
            Ok(_) => {
                println!("\n[SUCCESS] HTML Analysis saved: {}", filename);
                println!("[INFO] Open the file with a browser to view the analysis");
            }
            Err(e) => {
                println!("[ERROR] Failed to save HTML file: {}", e);
            }
        }
        
        print_analysis_summary(latest_analysis);
        
        // Return trading signal
        return Some(latest_analysis.ema_above.to_string());
        
    } else {
        println!("[WARNING] Unable to analyze EMA");
        return None;
    }
}

fn generate_analysis_html(analysis: &indicator_math::EmaAnalysis) -> String {
    let time_str = chrono::DateTime::from_timestamp(analysis.time_candle as i64, 0)
        .unwrap_or_default()
        .format("%Y-%m-%d %H:%M:%S");
    
    let (signal, signal_color, recommendation) = determine_trading_signal(analysis);
    
    format!(r#"
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>EMA Analysis - {}</title>
    <style>
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        body {{
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            padding: 20px;
            color: #333;
        }}
        .container {{
            max-width: 1400px;
            margin: 0 auto;
            background: white;
            border-radius: 15px;
            box-shadow: 0 10px 40px rgba(0,0,0,0.2);
            overflow: hidden;
        }}
        .header {{
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            padding: 30px;
            text-align: center;
        }}
        .header h1 {{ font-size: 2.5em; margin-bottom: 10px; }}
        .header .time {{ font-size: 1.2em; opacity: 0.9; }}
        .signal-banner {{
            background: {};
            color: white;
            padding: 20px;
            text-align: center;
            font-size: 1.5em;
            font-weight: bold;
        }}
        .content {{ padding: 30px; }}
        table {{
            width: 100%;
            border-collapse: collapse;
            margin: 20px 0;
            box-shadow: 0 2px 10px rgba(0,0,0,0.1);
        }}
        th {{
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            padding: 15px;
            text-align: left;
            font-weight: 600;
            text-transform: uppercase;
        }}
        td {{ padding: 12px 15px; border-bottom: 1px solid #f0f0f0; }}
        tr:hover {{ background: #f8f9ff; }}
        .label {{ font-weight: 600; color: #667eea; width: 40%; }}
        .value {{ color: #333; font-family: 'Courier New', monospace; }}
        .section-title {{
            font-size: 1.5em;
            color: #667eea;
            margin: 30px 0 15px 0;
            padding-bottom: 10px;
            border-bottom: 3px solid #667eea;
        }}
        .recommendation {{
            background: linear-gradient(135deg, #f093fb 0%, #f5576c 100%);
            color: white;
            padding: 25px;
            border-radius: 10px;
            margin: 20px 0;
            font-size: 1.1em;
            line-height: 1.6;
        }}
        .green {{ color: #10b981; font-weight: bold; }}
        .red {{ color: #ef4444; font-weight: bold; }}
        .up {{ color: #10b981; }}
        .down {{ color: #ef4444; }}
        .neutral {{ color: #6b7280; }}
        .footer {{
            text-align: center;
            padding: 20px;
            background: #f9fafb;
            color: #6b7280;
        }}
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>EMA Technical Analysis</h1>
            <div class="time">{}</div>
        </div>
        
        <div class="signal-banner">
            {} {}
        </div>
        
        <div class="content">
            <div class="section-title">Candle Information</div>
            <table>
                <tr><td class="label">Time</td><td class="value">{}</td></tr>
                <tr><td class="label">Candle Color</td><td class="value {}">{}</td></tr>
                <tr><td class="label">Previous -1</td><td class="value">{}</td></tr>
                <tr><td class="label">Previous -3</td><td class="value">{}</td></tr>
            </table>
            
            <div class="section-title">EMA Short (Period: 9)</div>
            <table>
                <tr><td class="label">Value</td><td class="value">{:.5}</td></tr>
                <tr><td class="label">Slope Value</td><td class="value">{:.5}</td></tr>
                <tr><td class="label">Slope Direction</td><td class="value {}">{}</td></tr>
                <tr><td class="label">Turn Type</td><td class="value">{}</td></tr>
                <tr><td class="label">Distance from Turn</td><td class="value">{} bars</td></tr>
                <tr><td class="label">Position vs Candle</td><td class="value">{}</td></tr>
            </table>
            
            <div class="section-title">EMA Long (Period: 21)</div>
            <table>
                <tr><td class="label">Value</td><td class="value">{:.5}</td></tr>
                <tr><td class="label">Slope Value</td><td class="value">{:.5}</td></tr>
                <tr><td class="label">Slope Direction</td><td class="value {}">{}</td></tr>
                <tr><td class="label">Turn Type</td><td class="value">{}</td></tr>
                <tr><td class="label">Distance from Turn</td><td class="value">{} bars</td></tr>
                <tr><td class="label">Position vs Candle</td><td class="value">{}</td></tr>
            </table>
            
            <div class="section-title">EMA Relationship</div>
            <table>
                <tr><td class="label">Position</td><td class="value">{}</td></tr>
                <tr><td class="label">Difference</td><td class="value">{:.5}</td></tr>
            </table>
            
            <div class="section-title">Crossover Analysis</div>
            <table>
                <tr><td class="label">Type</td><td class="value">{}</td></tr>
                <tr><td class="label">Distance from Cut</td><td class="value">{} bars</td></tr>
            </table>
            
            <div class="section-title">Turn Type History</div>
            <table>
                <tr><td class="label">Current</td><td class="value">{}</td></tr>
                <tr><td class="label">Back -1</td><td class="value">{}</td></tr>
                <tr><td class="label">Back -2</td><td class="value">{}</td></tr>
                <tr><td class="label">Back -3</td><td class="value">{}</td></tr>
                <tr><td class="label">Back -4</td><td class="value">{}</td></tr>
            </table>
            
            <div class="recommendation">
                <h3>Trading Recommendation</h3>
                <div>{}</div>
            </div>
        </div>
        
        <div class="footer">
            Generated by Rust Trading Bot | Powered by indicator_math v4.0
        </div>
    </div>
</body>
</html>
"#,
        time_str,
        time_str,
        signal,
        if signal.contains("BUY") { "🔺" } else if signal.contains("SELL") { "🔻" } else { "⏸️" },
        time_str,
        if analysis.color_candle == "Green" { "green" } else { "red" },
        analysis.color_candle,
        analysis.previous_color_back1,
        analysis.previous_color_back3,
        analysis.ema_short_value,
        analysis.ema_short_slope_value,
        get_slope_class(analysis.ema_short_slope_direction),
        analysis.ema_short_slope_direction,
        analysis.is_ema_short_turn_type,
        analysis.short_distance_from_last_turn,
        analysis.position_short,
        analysis.ema_long_value,
        analysis.ema_long_slope_value,
        get_slope_class(analysis.ema_long_slope_direction),
        analysis.ema_long_slope_direction,
        analysis.is_ema_long_turn_type,
        analysis.long_distance_from_last_turn,
        analysis.position_long,
        analysis.ema_above,
        analysis.ema_above_diff,
        analysis.is_ema_cut_type,
        analysis.distance_from_cut_point,
        analysis.is_ema_short_turn_type,
        analysis.is_ema_short_turn_type_back1,
        analysis.is_ema_short_turn_type_back2,
        analysis.is_ema_short_turn_type_back3,
        analysis.is_ema_short_turn_type_back4,
        recommendation,
        signal_color
    )
}

fn get_slope_class(direction: &str) -> &str {
    match direction {
        "Up" => "up",
        "Down" => "down",
        _ => "neutral"
    }
}

fn determine_trading_signal(analysis: &indicator_math::EmaAnalysis) -> (String, String, String) {
    let is_golden = analysis.is_ema_cut_type == "GoldenCross";
    let is_death = analysis.is_ema_cut_type == "DeathCross";
    let cut_recent = analysis.distance_from_cut_point < 5;
    let short_above = analysis.ema_above == "ShortAbove";
    
    if is_golden && cut_recent {
        (
            "STRONG BUY SIGNAL".to_string(),
            "#10b981".to_string(),
            format!(
                "Golden Cross occurred {} bars ago!<br>\
                 EMA Short crossed above EMA Long<br>\
                 Short Slope: {}<br>\
                 Difference: {:.5}<br>\
                 <strong>Recommendation: CALL (Buy)</strong>",
                analysis.distance_from_cut_point,
                analysis.ema_short_slope_direction,
                analysis.ema_above_diff
            )
        )
    } else if is_death && cut_recent {
        (
            "STRONG SELL SIGNAL".to_string(),
            "#ef4444".to_string(),
            format!(
                "Death Cross occurred {} bars ago!<br>\
                 EMA Short crossed below EMA Long<br>\
                 Short Slope: {}<br>\
                 Difference: {:.5}<br>\
                 <strong>Recommendation: PUT (Sell)</strong>",
                analysis.distance_from_cut_point,
                analysis.ema_short_slope_direction,
                analysis.ema_above_diff
            )
        )
    } else if short_above && analysis.ema_short_slope_direction == "Up" {
        (
            "BUY SIGNAL".to_string(),
            "#3b82f6".to_string(),
            format!(
                "EMA Short above EMA Long<br>\
                 Short is rising (Slope: Up)<br>\
                 Difference: {:.5}<br>\
                 <strong>Recommendation: CALL (Buy)</strong>",
                analysis.ema_above_diff
            )
        )
    } else if !short_above && analysis.ema_short_slope_direction == "Down" {
        (
            "SELL SIGNAL".to_string(),
            "#f97316".to_string(),
            format!(
                "EMA Short below EMA Long<br>\
                 Short is falling (Slope: Down)<br>\
                 Difference: {:.5}<br>\
                 <strong>Recommendation: PUT (Sell)</strong>",
                analysis.ema_above_diff
            )
        )
    } else {
        (
            "NEUTRAL / WAIT".to_string(),
            "#6b7280".to_string(),
            "No clear signal - wait for better opportunity<br>\
             Consider waiting for crossover or clearer slope direction".to_string()
        )
    }
}

fn print_analysis_summary(analysis: &indicator_math::EmaAnalysis) {
    println!("\n{}", "=".repeat(80));
    println!("                     ANALYSIS SUMMARY");
    println!("{}", "=".repeat(80));
    
    let (signal, _, _) = determine_trading_signal(analysis);
    println!("\n[SIGNAL] {}", signal);
    println!("[EMA] Short: {:.5} | Long: {:.5}", analysis.ema_short_value, analysis.ema_long_value);
    println!("[POSITION] {} | Diff: {:.5}", analysis.ema_above, analysis.ema_above_diff);
    println!("[CROSSOVER] {} ({} bars ago)", analysis.is_ema_cut_type, analysis.distance_from_cut_point);
    println!("[TURN HISTORY] Current: {} | -1: {} | -2: {} | -3: {} | -4: {}", 
             analysis.is_ema_short_turn_type,
             analysis.is_ema_short_turn_type_back1,
             analysis.is_ema_short_turn_type_back2,
             analysis.is_ema_short_turn_type_back3,
             analysis.is_ema_short_turn_type_back4);
    
    println!("{}", "=".repeat(80));
}

fn thread_b(rx: Receiver<Message>, stop_flag: Arc<AtomicBool>, api_token: String, time_offset: Arc<AtomicI64>) {
    println!("\n{}", "=".repeat(50));
    println!("[INFO] Thread B ready - Keep-Alive Mode");
    if api_token.is_empty() {
        println!("[WARNING] No API token provided - using demo mode");
    } else {
        println!("[INFO] API token configured - live trading enabled");
    }
    println!("{}\n", "=".repeat(50));
    
    let rt = tokio::runtime::Runtime::new().unwrap();
    
    let mut total_requests = 0u64;
    let mut success_count = 0u64;
    let mut fail_count = 0u64;
    let mut reconnect_count = 0u32;
    
    // Trading statistics
    let mut total_trades = 0u64;
    let mut winning_trades = 0u64;
    let mut losing_trades = 0u64;
    let mut total_profit = 0.0f64;
    
    let mut ws = DerivWebSocket::new(api_token, time_offset.clone());
    
    match rt.block_on(ws.connect()) {
        Ok(_) => println!("[OK] Initial connection successful"),
        Err(e) => {
            println!("[ERROR] Failed to connect: {}", e);
            return;
        }
    }
    
    let mut last_ping = std::time::Instant::now();
    let mut last_time_sync = std::time::Instant::now();
    
    // Trading configuration
    const STAKE_AMOUNT: f64 = 1.0;
    const TRADE_DURATION: u32 = 1;
    const TIME_SYNC_INTERVAL: u64 = 1800;  // 30 minutes in seconds
    
    loop {
        // Check if need to re-sync time (every 30 minutes)
        if last_time_sync.elapsed() > StdDuration::from_secs(TIME_SYNC_INTERVAL) && ws.is_connected {
            println!("\n[TIME SYNC] 30 minutes elapsed - re-syncing time...");
            match rt.block_on(ws.sync_time()) {
                Ok(_) => {
                    println!("[TIME SYNC] Re-sync successful");
                    last_time_sync = std::time::Instant::now();
                }
                Err(e) => {
                    println!("[WARNING] Time re-sync failed: {}", e);
                }
            }
        }
        
        if last_ping.elapsed() > StdDuration::from_secs(30) && ws.is_connected {
            if let Err(e) = rt.block_on(ws.ping()) {
                println!("[WARNING] Ping failed: {} - may need reconnect", e);
                ws.is_connected = false;
            }
            last_ping = std::time::Instant::now();
        }
        
        match rx.recv_timeout(StdDuration::from_millis(100)) {
            Ok(Message::FetchCandles(symbol, count)) => {
                if stop_flag.load(Ordering::Relaxed) {
                    break;
                }
                
                total_requests += 1;
                
                // Display synced time
                let synced_time = ws.get_synced_time();
                let synced_datetime = chrono::DateTime::from_timestamp(synced_time, 0)
                    .unwrap_or_default()
                    .format("%Y-%m-%d %H:%M:%S");
                
                println!("\n{}", "=".repeat(50));
                println!("[ALERT] Thread B fetching data (request #{})", total_requests);
                println!("[TIME] Local: {}", Local::now().format("%H:%M:%S"));
                println!("[TIME] Synced (Deriv): {}", synced_datetime);
                println!("[STATUS] Connection: {}", if ws.is_connected { "Active" } else { "Disconnected" });
                println!("{}", "=".repeat(50));
                
                if !ws.is_connected {
                    println!("[WARNING] Connection lost - reconnecting...");
                    reconnect_count += 1;
                    
                    match rt.block_on(ws.reconnect(5)) {
                        Ok(_) => {
                            println!("[OK] Reconnect successful");
                            last_ping = std::time::Instant::now();
                        }
                        Err(e) => {
                            fail_count += 1;
                            println!("[ERROR] Reconnect failed: {}", e);
                            println!("[INFO] Skipping this round...\n");
                            continue;
                        }
                    }
                }
                
                match rt.block_on(ws.fetch_candles(&symbol, count)) {
                    Ok(candles) => {
                        success_count += 1;
                        println!("[OK] Data fetched successfully - Symbol: {}", symbol);
                        display_candles(&candles);
                        
                        // Analyze and get trading signal
                        if let Some(signal) = analyze_candles_with_indicators(&candles) {
                            println!("\n{}", "=".repeat(60));
                            println!("[SIGNAL] EMA Analysis: {}", signal);
                            
                            match signal.as_str() {
                                "ShortAbove" => {
                                    println!("[DECISION] EMA Short is above Long -> CALL");
                                    
                                    // Execute CALL trade
                                    match rt.block_on(execute_trade(&mut ws, &signal, STAKE_AMOUNT, TRADE_DURATION)) {
                                        Ok(result) => {
                                            total_trades += 1;
                                            if result.success {
                                                winning_trades += 1;
                                                println!("[TRADE] WIN! +${:.2}", result.profit);
                                            } else {
                                                losing_trades += 1;
                                                println!("[TRADE] LOSS! ${:.2}", result.profit);
                                            }
                                            total_profit += result.profit;
                                            
                                            println!("\n[TRADE STATS]");
                                            println!("  Total Trades: {}", total_trades);
                                            println!("  Wins: {} | Losses: {}", winning_trades, losing_trades);
                                            println!("  Win Rate: {:.1}%", (winning_trades as f64 / total_trades as f64) * 100.0);
                                            println!("  Total P/L: ${:.2}", total_profit);
                                        }
                                        Err(e) => {
                                            println!("[TRADE ERROR] {}", e);
                                        }
                                    }
                                }
                                "LongAbove" => {
                                    println!("[DECISION] EMA Long is above Short -> PUT");
                                    
                                    // Execute PUT trade
                                    match rt.block_on(execute_trade(&mut ws, &signal, STAKE_AMOUNT, TRADE_DURATION)) {
                                        Ok(result) => {
                                            total_trades += 1;
                                            if result.success {
                                                winning_trades += 1;
                                                println!("[TRADE] WIN! +${:.2}", result.profit);
                                            } else {
                                                losing_trades += 1;
                                                println!("[TRADE] LOSS! ${:.2}", result.profit);
                                            }
                                            total_profit += result.profit;
                                            
                                            println!("\n[TRADE STATS]");
                                            println!("  Total Trades: {}", total_trades);
                                            println!("  Wins: {} | Losses: {}", winning_trades, losing_trades);
                                            println!("  Win Rate: {:.1}%", (winning_trades as f64 / total_trades as f64) * 100.0);
                                            println!("  Total P/L: ${:.2}", total_profit);
                                        }
                                        Err(e) => {
                                            println!("[TRADE ERROR] {}", e);
                                        }
                                    }
                                }
                                "Equal" => {
                                    println!("[DECISION] EMAs are Equal (Parallel) -> IDLE (No Trade)");
                                    println!("[INFO] Waiting for next signal...");
                                }
                                _ => {
                                    println!("[DECISION] Unknown signal -> IDLE");
                                }
                            }
                            println!("{}", "=".repeat(60));
                        }
                        
                        let success_rate = (success_count as f64 / total_requests as f64) * 100.0;
                        println!("\n[STATS] Success: {}/{} ({:.1}%), Fail: {}, Reconnects: {}", 
                                 success_count, total_requests, success_rate, fail_count, reconnect_count);
                    }
                    Err(e) => {
                        fail_count += 1;
                        println!("[ERROR] Failed to fetch data: {}", e);
                        
                        if !ws.is_connected {
                            println!("[INFO] Will reconnect on next round");
                        }
                        
                        let success_rate = (success_count as f64 / total_requests as f64) * 100.0;
                        println!("\n[STATS] Success: {}/{} ({:.1}%), Fail: {}, Reconnects: {}", 
                                 success_count, total_requests, success_rate, fail_count, reconnect_count);
                    }
                }
                
                println!("\n[OK] Thread B finished\n");
            }
            Ok(Message::Stop) => {
                println!("\n[INFO] Stop signal received");
                break;
            }
            Err(_) => {
                continue;
            }
        }
    }
    
    println!("\n{}", "=".repeat(50));
    println!("[INFO] Thread B stopped");
    println!("[FINAL STATS]:");
    println!("  Data Fetching:");
    println!("    Total Requests: {}", total_requests);
    println!("    Success: {} ({:.1}%)", success_count, (success_count as f64 / total_requests as f64) * 100.0);
    println!("    Failed: {}", fail_count);
    println!("    Reconnects: {}", reconnect_count);
    println!("  Trading:");
    println!("    Total Trades: {}", total_trades);
    println!("    Wins: {} | Losses: {}", winning_trades, losing_trades);
    if total_trades > 0 {
        println!("    Win Rate: {:.1}%", (winning_trades as f64 / total_trades as f64) * 100.0);
        println!("    Total P/L: ${:.2}", total_profit);
        println!("    Average P/L per trade: ${:.2}", total_profit / total_trades as f64);
    }
    println!("{}", "=".repeat(50));
}

fn thread_a(
    duration_minutes: Option<i64>,
    end_time_str: Option<&str>,
    tx: Sender<Message>,
    stop_flag: Arc<AtomicBool>,
    timeframe: u32
) {
    let start_time = Local::now();
    println!("[START] Thread A started");
    println!("[TIME] Start time: {}", start_time.format("%Y-%m-%d %H:%M:%S"));
    println!("[TIMEFRAME] Timeframe: {} minutes", timeframe);
    
    let end_time = if let Some(time_str) = end_time_str {
        let parts: Vec<&str> = time_str.split(':').collect();
        let hour: u32 = parts[0].parse().unwrap_or(23);
        let minute: u32 = parts[1].parse().unwrap_or(0);
        
        let mut end = start_time
            .with_hour(hour).unwrap()
            .with_minute(minute).unwrap()
            .with_second(0).unwrap()
            .with_nanosecond(0).unwrap();
        
        if end <= start_time {
            end = end + Duration::days(1);
        }
        
        println!("[TARGET] Will run until: {}", end.format("%Y-%m-%d %H:%M:%S"));
        end
    } else if let Some(minutes) = duration_minutes {
        let end = start_time + Duration::minutes(minutes);
        println!("[TARGET] Will run for {} minutes", minutes);
        end
    } else {
        println!("[ERROR] Please specify time");
        return;
    };
    
    println!("{}\n", "-".repeat(50));
    
    let mut last_minute = 99;
    let mut last_minute_logged = 99;
    let mut check_count = 0u64;
    
    loop {
        let current_time = Local::now();
        
        if current_time >= end_time || stop_flag.load(Ordering::Relaxed) {
            break;
        }
        
        let current_minute = current_time.minute();
        check_count += 1;
        
        let remaining = end_time - current_time;
        let hours = remaining.num_hours();
        let minutes = remaining.num_minutes() % 60;
        let seconds = remaining.num_seconds() % 60;
        
        print!(
            "\r[TIME] Current: {} | Remaining: {:02}:{:02}:{:02}",
            current_time.format("%H:%M:%S"),
            hours, minutes, seconds
        );
        io::stdout().flush().unwrap();
        
        if current_minute != last_minute_logged {
            println!(
                "\n[STATUS] Running - Time: {} | Remaining: {}h {}m {}s",
                current_time.format("%H:%M:%S"),
                hours, minutes, seconds
            );
            last_minute_logged = current_minute;
        }
        
        if current_minute % timeframe == 0 && current_minute != last_minute {
            println!("\n[TRIGGER] Calling Thread B to fetch data (minute {} - matches Timeframe {}m)", 
                     current_minute, timeframe);
            let _ = tx.send(Message::FetchCandles("R_100".to_string(), 20));
            last_minute = current_minute;
        }
        
        thread::sleep(StdDuration::from_millis(500));
        
        if check_count % 1000 == 0 {
            println!("\n[HEALTH] Check count = {}", check_count);
        }
    }
    
    println!("\n\n{}", "=".repeat(50));
    println!("[FINISH] Thread A finished");
    println!("[TIME] End time: {}", Local::now().format("%Y-%m-%d %H:%M:%S"));
    println!("[STATS] Total checks: {}", check_count);
    println!("{}", "=".repeat(50));
    
    stop_flag.store(true, Ordering::Relaxed);
    let _ = tx.send(Message::Stop);
}

fn main() {
    println!("\n{}", "=".repeat(50));
    println!("   Rust Trading Bot - Keep-Alive WebSocket");
    println!("   (Persistent Connection + Auto-Reconnect)");
    println!("{}\n", "=".repeat(50));
    
    // ============================================
    // CONFIGURATION - ใส่ API Token ตรงนี้
    // ============================================
    const API_TOKEN: &str = "";  // ใส่ Deriv API Token ตรงนี้
    // ตัวอย่าง: const API_TOKEN: &str = "xxxxxxxxxxxxxxxxxxxxxx";
    
    // หรือเก็บใน environment variable
    let api_token = std::env::var("DERIV_API_TOKEN")
        .unwrap_or_else(|_| API_TOKEN.to_string());
    
    if api_token.is_empty() {
        println!("[WARNING] No API token configured!");
        println!("[WARNING] Trading will not work without a valid token");
        println!("[INFO] To add token:");
        println!("[INFO]   1. Edit const API_TOKEN in main()");
        println!("[INFO]   2. Or set DERIV_API_TOKEN environment variable");
        println!("{}\n", "=".repeat(50));
    } else {
        println!("[OK] API Token configured ({}...)", &api_token[..10.min(api_token.len())]);
        println!("{}\n", "=".repeat(50));
    }
    
    let stop_flag = Arc::new(AtomicBool::new(false));
    let stop_flag_clone = stop_flag.clone();
    
    // สร้าง time_offset สำหรับ sync เวลากับ Deriv server
    let time_offset = Arc::new(AtomicI64::new(0));
    
    ctrlc::set_handler(move || {
        println!("\n[WARNING] Stop signal received (Ctrl+C)");
        stop_flag_clone.store(true, Ordering::Relaxed);
    }).expect("Error setting Ctrl-C handler");
    
    let (tx, rx) = unbounded::<Message>();
    
    const TIMEFRAME: u32 = 1;
    
    println!("[CONFIG] Timeframe: {} minutes", TIMEFRAME);
    println!("[INFO] Will fetch data at minutes: ");
    for i in 0..12 {
        if i % TIMEFRAME == 0 {
            print!("{:02} ", i);
        }
    }
    println!("...\n");
    
    let duration_minutes = Some(30);
    let end_time_str = None;
    
    let stop_flag_b = stop_flag.clone();
    let api_token_clone = api_token.clone();
    let time_offset_clone = time_offset.clone();
    
    let handle_b = thread::spawn(move || {
        thread_b(rx, stop_flag_b, api_token_clone, time_offset_clone);
    });
    
    let stop_flag_a = stop_flag.clone();
    let handle_a = thread::spawn(move || {
        thread_a(duration_minutes, end_time_str, tx, stop_flag_a, TIMEFRAME);
    });
    
    handle_a.join().expect("Thread A panicked");
    handle_b.join().expect("Thread B panicked");
    
    println!("\n[OK] Program finished");
}