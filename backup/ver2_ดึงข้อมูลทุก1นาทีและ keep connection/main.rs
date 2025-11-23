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

use chrono::{Local, Duration, Timelike};
use crossbeam::channel::{unbounded, Sender, Receiver};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}, Mutex};
use std::thread;
use std::time::Duration as StdDuration;
use std::io::{self, Write};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage, WebSocketStream, MaybeTlsStream};
use futures_util::{StreamExt, SinkExt, stream::SplitSink, stream::SplitStream};
use tokio::net::TcpStream;

#[derive(Debug, Clone)]
enum Message {
    FetchCandles(String, u32), // (symbol, count)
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

type WsWrite = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, WsMessage>;
type WsRead = SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>;

// Keep-Alive WebSocket Manager
struct DerivWebSocket {
    write: Option<WsWrite>,
    read: Option<WsRead>,
    is_connected: bool,
    connection_count: u32,
}

impl DerivWebSocket {
    fn new() -> Self {
        DerivWebSocket {
            write: None,
            read: None,
            is_connected: false,
            connection_count: 0,
        }
    }

    async fn connect(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let deriv_url = "wss://ws.derivws.com/websockets/v3?app_id=1089";
        
        println!("[WS] กำลังเชื่อมต่อ Deriv WebSocket...");
        
        let connect_future = connect_async(deriv_url);
        let timeout_duration = tokio::time::Duration::from_secs(10);
        
        let (ws_stream, _) = match tokio::time::timeout(timeout_duration, connect_future).await {
            Ok(result) => result?,
            Err(_) => return Err("Connection timeout (10 seconds)".into()),
        };
        
        self.connection_count += 1;
        println!("[WS] เชื่อมต่อสำเร็จ! (ครั้งที่ {})", self.connection_count);
        
        let (write, read) = ws_stream.split();
        self.write = Some(write);
        self.read = Some(read);
        self.is_connected = true;
        
        Ok(())
    }

    async fn reconnect(&mut self, max_retries: u32) -> Result<(), Box<dyn std::error::Error>> {
        println!("[WS] กำลัง Reconnect...");
        self.is_connected = false;
        
        for attempt in 1..=max_retries {
            match self.connect().await {
                Ok(_) => {
                    println!("[SUCCESS] Reconnect สำเร็จในครั้งที่ {}", attempt);
                    return Ok(());
                }
                Err(e) => {
                    if attempt >= max_retries {
                        println!("[FAILED] Reconnect ล้มเหลวหลัง {} ครั้ง", max_retries);
                        return Err(e);
                    }
                    println!("[RETRY] ครั้งที่ {} ล้มเหลว: {} - รอ 3 วินาที...", attempt, e);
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

        // ส่ง request
        if let Some(ref mut write) = self.write {
            match write.send(WsMessage::Text(request.to_string())).await {
                Ok(_) => println!("[WS] ส่ง request: {}", symbol),
                Err(e) => {
                    self.is_connected = false;
                    return Err(format!("Failed to send request: {}", e).into());
                }
            }
        } else {
            return Err("Write stream not available".into());
        }

        // รอรับข้อมูล - วนลูปจนกว่าจะได้ Text message
        if let Some(ref mut read) = self.read {
            let timeout_duration = tokio::time::Duration::from_secs(15);
            let start_time = tokio::time::Instant::now();
            
            loop {
                // ตรวจสอบ timeout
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
                                    println!("[WS] ได้รับข้อมูล {} candles", candles.len());
                                    return Ok(candles);
                                }
                                
                                // ถ้าไม่ใช่ candles data ให้รอ message ถัดไป
                                continue;
                            }
                            Ok(WsMessage::Close(_)) => {
                                self.is_connected = false;
                                return Err("Connection closed by server".into());
                            }
                            Ok(WsMessage::Ping(data)) => {
                                // ตอบกลับ Pong อัตโนมัติ
                                if let Some(ref mut write) = self.write {
                                    let _ = write.send(WsMessage::Pong(data)).await;
                                }
                                println!("[WS] Received Ping - sent Pong");
                                continue; // รอ message ถัดไป
                            }
                            Ok(WsMessage::Pong(_)) => {
                                println!("[WS] Received Pong");
                                continue; // รอ message ถัดไป
                            }
                            Err(e) => {
                                self.is_connected = false;
                                return Err(format!("WebSocket error: {}", e).into());
                            }
                            _ => {
                                println!("[WS] Received other message type");
                                continue; // รอ message ถัดไป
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
        let change_symbol = if change >= 0.0 { "↑" } else { "↓" };
        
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
        
        println!("\n[STATS] การเปลี่ยนแปลงรวม: {:.5} ({:.2}%)", total_change, change_percent);
        
        let highest = candles.iter().map(|c| c.high).fold(f64::NEG_INFINITY, f64::max);
        let lowest = candles.iter().map(|c| c.low).fold(f64::INFINITY, f64::min);
        
        println!("[STATS] ราคาสูงสุด: {:.5}", highest);
        println!("[STATS] ราคาต่ำสุด: {:.5}", lowest);
        println!("[STATS] Range: {:.5}", highest - lowest);
    }
    
    println!();
}

fn thread_b(rx: Receiver<Message>, stop_flag: Arc<AtomicBool>) {
    println!("\n{}", "=".repeat(50));
    println!("[INFO] Thread B พร้อมทำงาน - Keep-Alive Mode");
    println!("{}\n", "=".repeat(50));
    
    let rt = tokio::runtime::Runtime::new().unwrap();
    
    // สถิติ
    let mut total_requests = 0u64;
    let mut success_count = 0u64;
    let mut fail_count = 0u64;
    let mut reconnect_count = 0u32;
    
    // สร้าง WebSocket Manager
    let mut ws = DerivWebSocket::new();
    
    // เชื่อมต่อครั้งแรก
    match rt.block_on(ws.connect()) {
        Ok(_) => println!("[OK] เชื่อมต่อเริ่มต้นสำเร็จ"),
        Err(e) => {
            println!("[ERROR] ไม่สามารถเชื่อมต่อเริ่มต้นได้: {}", e);
            return;
        }
    }
    
    // Ping timer - ส่ง ping ทุก 30 วินาที
    let mut last_ping = std::time::Instant::now();
    
    loop {
        // ตรวจสอบว่าต้อง ping หรือไม่
        if last_ping.elapsed() > StdDuration::from_secs(30) && ws.is_connected {
            if let Err(e) = rt.block_on(ws.ping()) {
                println!("[WARNING] Ping failed: {} - อาจต้อง reconnect", e);
                ws.is_connected = false;
            }
            last_ping = std::time::Instant::now();
        }
        
        // รอรับคำสั่ง (non-blocking)
        match rx.recv_timeout(StdDuration::from_millis(100)) {
            Ok(Message::FetchCandles(symbol, count)) => {
                if stop_flag.load(Ordering::Relaxed) {
                    break;
                }
                
                total_requests += 1;
                
                println!("\n{}", "=".repeat(50));
                println!("[ALERT] Thread B ดึงข้อมูล (ครั้งที่ {})", total_requests);
                println!("[TIME] {}", Local::now().format("%H:%M:%S"));
                println!("[STATUS] Connection: {}", if ws.is_connected { "Active" } else { "Disconnected" });
                println!("{}", "=".repeat(50));
                
                // ถ้าไม่ connected ให้ reconnect ก่อน
                if !ws.is_connected {
                    println!("[WARNING] Connection lost - กำลัง reconnect...");
                    reconnect_count += 1;
                    
                    match rt.block_on(ws.reconnect(5)) {
                        Ok(_) => {
                            println!("[OK] Reconnect สำเร็จ");
                            last_ping = std::time::Instant::now(); // รีเซ็ต ping timer
                        }
                        Err(e) => {
                            fail_count += 1;
                            println!("[ERROR] Reconnect ล้มเหลว: {}", e);
                            println!("[INFO] ข้ามรอบนี้ไป...\n");
                            continue;
                        }
                    }
                }
                
                // ดึงข้อมูล Candles
                match rt.block_on(ws.fetch_candles(&symbol, count)) {
                    Ok(candles) => {
                        success_count += 1;
                        println!("[OK] ดึงข้อมูลสำเร็จ - Symbol: {}", symbol);
                        display_candles(&candles);
                        
                        if let Some(last_candle) = candles.last() {
                            let trend = if last_candle.close > last_candle.open {
                                "BULLISH (ขาขึ้น)"
                            } else {
                                "BEARISH (ขาลง)"
                            };
                            println!("[ANALYSIS] Trend: {}", trend);
                            println!("[ANALYSIS] ราคาปัจจุบัน: {:.5}", last_candle.close);
                        }
                        
                        let success_rate = (success_count as f64 / total_requests as f64) * 100.0;
                        println!("\n[STATS] Success: {}/{} ({:.1}%), Fail: {}, Reconnects: {}", 
                                 success_count, total_requests, success_rate, fail_count, reconnect_count);
                    }
                    Err(e) => {
                        fail_count += 1;
                        println!("[ERROR] ดึงข้อมูลล้มเหลว: {}", e);
                        
                        // ถ้าเป็น connection error ให้ทำเครื่องหมายว่าต้อง reconnect
                        if !ws.is_connected {
                            println!("[INFO] จะ reconnect ในรอบถัดไป");
                        }
                        
                        let success_rate = (success_count as f64 / total_requests as f64) * 100.0;
                        println!("\n[STATS] Success: {}/{} ({:.1}%), Fail: {}, Reconnects: {}", 
                                 success_count, total_requests, success_rate, fail_count, reconnect_count);
                    }
                }
                
                println!("\n[OK] Thread B เสร็จสิ้น\n");
            }
            Ok(Message::Stop) => {
                println!("\n[INFO] ได้รับคำสั่งหยุด");
                break;
            }
            Err(_) => {
                // Timeout - ไม่มีคำสั่ง ทำงานต่อ
                continue;
            }
        }
    }
    
    println!("\n{}", "=".repeat(50));
    println!("[INFO] Thread B หยุดทำงาน");
    println!("[FINAL STATS]:");
    println!("  Total Requests: {}", total_requests);
    println!("  Success: {} ({:.1}%)", success_count, (success_count as f64 / total_requests as f64) * 100.0);
    println!("  Failed: {}", fail_count);
    println!("  Reconnects: {}", reconnect_count);
    println!("  Connection Count: {}", ws.connection_count);
    println!("{}", "=".repeat(50));
}

fn thread_a(
    duration_minutes: Option<i64>,
    end_time_str: Option<&str>,
    tx: Sender<Message>,
    stop_flag: Arc<AtomicBool>
) {
    let start_time = Local::now();
    println!("[START] Thread A เริ่มทำงาน");
    println!("[TIME] เวลาเริ่มต้น: {}", start_time.format("%Y-%m-%d %H:%M:%S"));
    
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
        
        println!("[TARGET] จะทำงานจนถึง: {}", end.format("%Y-%m-%d %H:%M:%S"));
        end
    } else if let Some(minutes) = duration_minutes {
        let end = start_time + Duration::minutes(minutes);
        println!("[TARGET] จะทำงาน {} นาที", minutes);
        end
    } else {
        println!("[ERROR] กรุณาระบุเวลา");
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
            "\r[TIME] เวลาปัจจุบัน: {} | เหลือเวลา: {:02}:{:02}:{:02}",
            current_time.format("%H:%M:%S"),
            hours, minutes, seconds
        );
        io::stdout().flush().unwrap();
        
        if current_minute != last_minute_logged {
            println!(
                "\n[STATUS] ทำงานต่อเนื่อง - เวลา: {} | เหลือ: {}h {}m {}s",
                current_time.format("%H:%M:%S"),
                hours, minutes, seconds
            );
            last_minute_logged = current_minute;
        }
        
        // ดึงข้อมูลทุกๆ 1 นาที (เมื่อนาทีเปลี่ยน)
        if current_minute != last_minute {
            println!("\n[TRIGGER] เรียก Thread B ดึงข้อมูล (นาทีที่ {})...", current_minute);
            let _ = tx.send(Message::FetchCandles("R_100".to_string(), 20));
            last_minute = current_minute;
        }
        
        thread::sleep(StdDuration::from_millis(500));
        
        if check_count % 1000 == 0 {
            println!("\n[HEALTH] Check count = {}", check_count);
        }
    }
    
    println!("\n\n{}", "=".repeat(50));
    println!("[FINISH] Thread A หมดเวลาทำงาน");
    println!("[TIME] เวลาสิ้นสุด: {}", Local::now().format("%Y-%m-%d %H:%M:%S"));
    println!("[STATS] จำนวนรอบทั้งหมด: {}", check_count);
    println!("{}", "=".repeat(50));
    
    stop_flag.store(true, Ordering::Relaxed);
    let _ = tx.send(Message::Stop);
}

fn main() {
    println!("\n{}", "=".repeat(50));
    println!("   Rust Trading Bot - Keep-Alive WebSocket");
    println!("   (Persistent Connection + Auto-Reconnect)");
    println!("{}\n", "=".repeat(50));
    
    let stop_flag = Arc::new(AtomicBool::new(false));
    let stop_flag_clone = stop_flag.clone();
    
    ctrlc::set_handler(move || {
        println!("\n[WARNING] ได้รับสัญญาณหยุด (Ctrl+C)");
        stop_flag_clone.store(true, Ordering::Relaxed);
    }).expect("Error setting Ctrl-C handler");
    
    let (tx, rx) = unbounded::<Message>();
    
    // ========================================
    // เลือกโหมดการทำงาน
    // ========================================
    
    // โหมด 1: ทดสอบ 5 นาที
    let duration_minutes = Some(5);
    let end_time_str = None;
    
    // โหมด 2: รันจาก 04:00 - 23:00
    // let duration_minutes = None;
    // let end_time_str = Some("23:00");
    
    let stop_flag_b = stop_flag.clone();
    
    let handle_b = thread::spawn(move || {
        thread_b(rx, stop_flag_b);
    });
    
    let stop_flag_a = stop_flag.clone();
    let handle_a = thread::spawn(move || {
        thread_a(duration_minutes, end_time_str, tx, stop_flag_a);
    });
    
    handle_a.join().expect("Thread A panicked");
    handle_b.join().expect("Thread B panicked");
    
    println!("\n[OK] โปรแกรมสิ้นสุดการทำงาน");
}