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
// Code Ver 1 แบบ  connect socket ทุก ๆ 1 นาที 

use chrono::{Local, Duration, Timelike};
use crossbeam::channel::{unbounded, Sender, Receiver};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::thread;
use std::time::Duration as StdDuration;
use std::io::{self, Write};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use futures_util::{StreamExt, SinkExt};

#[derive(Debug, Clone)]
enum Message {
    TriggerThreadB,
    Stop,
}

#[derive(Debug, Serialize)]
struct DerivRequest {
    ticks_history: String,
    adjust_start_time: u8,
    count: u32,
    end: String,
    start: u8,
    style: String,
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

#[derive(Debug, Deserialize)]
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

// ฟังก์ชันดึงข้อมูล Candle พร้อม Auto-Reconnect
async fn fetch_candle_history_with_retry(
    symbol: &str, 
    count: u32,
    max_retries: u32
) -> Result<Vec<Candle>, Box<dyn std::error::Error>> {
    let mut attempt = 0;
    
    loop {
        attempt += 1;
        
        match fetch_candle_history(symbol, count).await {
            Ok(candles) => {
                if attempt > 1 {
                    println!("[SUCCESS] เชื่อมต่อสำเร็จในครั้งที่ {}", attempt);
                }
                return Ok(candles);
            }
            Err(e) => {
                if attempt >= max_retries {
                    println!("[FAILED] ล้มเหลวหลังจากพยายาม {} ครั้ง", max_retries);
                    return Err(e);
                }
                
                println!("[RETRY] ครั้งที่ {} ล้มเหลว: {} - รอ 2 วินาทีแล้วลองใหม่...", 
                         attempt, e);
                tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
            }
        }
    }
}

async fn fetch_candle_history(symbol: &str, count: u32) -> Result<Vec<Candle>, Box<dyn std::error::Error>> {
    let deriv_url = "wss://ws.derivws.com/websockets/v3?app_id=1089";
    
    println!("[WS] กำลังเชื่อมต่อ Deriv WebSocket...");
    
    // ตั้งค่า timeout สำหรับการเชื่อมต่อ
    let connect_future = connect_async(deriv_url);
    let timeout_duration = tokio::time::Duration::from_secs(10);
    
    let (ws_stream, _) = match tokio::time::timeout(timeout_duration, connect_future).await {
        Ok(result) => result?,
        Err(_) => return Err("Connection timeout (10 seconds)".into()),
    };
    
    println!("[WS] เชื่อมต่อสำเร็จ!");
    
    let (mut write, mut read) = ws_stream.split();
    
    // สร้าง request Deriv
    let request = json!({
        "ticks_history": symbol,
        "adjust_start_time": 1,
        "count": count,
        "end": "latest",
        "start": 1,
        "style": "candles",
        "granularity": 60
    });
    
    println!("[WS] ส่ง request: {}", symbol);
    write.send(WsMessage::Text(request.to_string())).await?;
    
    // รอรับข้อมูลพร้อม timeout
    let read_future = read.next();
    let read_timeout = tokio::time::Duration::from_secs(15);
    
    match tokio::time::timeout(read_timeout, read_future).await {
        Ok(Some(msg)) => {
            let msg = msg?;
            if let WsMessage::Text(text) = msg {
                let response: DerivResponse = serde_json::from_str(&text)?;
                
                if let Some(error) = response.error {
                    return Err(format!("Deriv API Error: {} - {}", error.code, error.message).into());
                }
                
                if let Some(candles) = response.candles {
                    println!("[WS] ได้รับข้อมูล {} candles", candles.len());
                    
                    // ปิด connection อย่างสะอาด
                    let _ = write.send(WsMessage::Close(None)).await;
                    
                    return Ok(candles);
                }
                
                return Err("No candles data in response".into());
            }
        }
        Ok(None) => return Err("Connection closed by server".into()),
        Err(_) => return Err("Read timeout (15 seconds)".into()),
    }
    
    Err("No data received".into())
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
    println!("[INFO] Thread B พร้อมทำงาน - รอสัญญาณ...");
    println!("{}\n", "=".repeat(50));
    
    let rt = tokio::runtime::Runtime::new().unwrap();
    
    // สถิติการทำงาน
    let mut total_attempts = 0u64;
    let mut success_count = 0u64;
    let mut fail_count = 0u64;
    
    loop {
        match rx.recv() {
            Ok(Message::TriggerThreadB) => {
                if stop_flag.load(Ordering::Relaxed) {
                    break;
                }
                
                total_attempts += 1;
                
                println!("\n{}", "=".repeat(50));
                println!("[ALERT] Thread B เริ่มทำงาน! (ครั้งที่ {})", total_attempts);
                println!("[TIME] เวลาที่ถูกเรียก: {}", Local::now().format("%H:%M:%S"));
                println!("{}", "=".repeat(50));
                
                println!("\n[TASK] กำลังดึงข้อมูล Candle History จาก Deriv.com...");
                
                let symbol = "R_100";
                let candle_count = 20;
                let max_retries = 5; // พยายามสูงสุด 5 ครั้ง
                
                match rt.block_on(fetch_candle_history_with_retry(symbol, candle_count, max_retries)) {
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
                            
                            // ตัวอย่างเงื่อนไขการเทรด (สามารถปรับแต่งได้)
                            let price_change = ((last_candle.close - last_candle.open) / last_candle.open) * 100.0;
                            if price_change.abs() > 0.5 {
                                println!("[SIGNAL] มีการเปลี่ยนแปลงมาก: {:.2}%", price_change);
                                // ใส่ logic การเทรดที่นี่
                            }
                        }
                        
                        // แสดงสถิติความสำเร็จ
                        let success_rate = (success_count as f64 / total_attempts as f64) * 100.0;
                        println!("\n[STATS] สถิติการทำงาน: Success {}/{} ({:.1}%), Fail: {}", 
                                 success_count, total_attempts, success_rate, fail_count);
                    }
                    Err(e) => {
                        fail_count += 1;
                        println!("[ERROR] ไม่สามารถดึงข้อมูลได้หลังจากพยายาม {} ครั้ง", max_retries);
                        println!("[ERROR] สาเหตุ: {}", e);
                        println!("[INFO] ข้ามรอบนี้ไป รอดึงข้อมูลรอบถัดไป...");
                        
                        let success_rate = (success_count as f64 / total_attempts as f64) * 100.0;
                        println!("\n[STATS] สถิติการทำงาน: Success {}/{} ({:.1}%), Fail: {}", 
                                 success_count, total_attempts, success_rate, fail_count);
                    }
                }
                
                println!("\n[OK] Thread B ทำงานเสร็จสิ้น\n");
            }
            Ok(Message::Stop) | Err(_) => {
                println!("\n{}", "=".repeat(50));
                println!("[INFO] Thread B หยุดทำงาน");
                println!("[FINAL STATS] ความสำเร็จรวม: {}/{} ({:.1}%)", 
                         success_count, total_attempts, 
                         (success_count as f64 / total_attempts as f64) * 100.0);
                println!("{}", "=".repeat(50));
                break;
            }
        }
    }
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
            println!("\n[TRIGGER] เรียก Thread B ดึงข้อมูล Deriv (นาทีที่ {})...", current_minute);
            let _ = tx.send(Message::TriggerThreadB);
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
    println!("   Rust Trading Bot - Deriv WebSocket");
    println!("   (with Auto-Reconnect & Error Recovery)");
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
    // let duration_minutes = Some(5);
    // let end_time_str = None;
    
    // โหมด 2: รันจาก 04:00 - 23:00
    let duration_minutes = None;
    let end_time_str = Some("23:00");
    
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