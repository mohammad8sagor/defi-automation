import requests
import json
import os
import asyncio
import aiohttp
from datetime import date, timedelta, datetime
from concurrent.futures import ThreadPoolExecutor
import time
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.mime.base import MIMEBase
from email import encoders
import csv
from typing import Dict, List, Tuple, Optional

class DeFiAnalyzer:
    def __init__(self, config: Dict = None):
        self.session = None
        self.base_protocols_url = "https://api.llama.fi/protocols"
        self.base_prices_url = "https://coins.llama.fi/prices/current"
        
        # Configuration
        self.config = config or {}
        self.email_config = self.config.get('email', {})
        self.telegram_config = self.config.get('telegram', {})
        self.sheets_config = self.config.get('google_sheets', {})
        
    async def __aenter__(self):
        # Create async HTTP session with optimized settings
        connector = aiohttp.TCPConnector(
            limit=100,  # Total connection pool size
            limit_per_host=10,  # Limit per host
            keepalive_timeout=30,
            enable_cleanup_closed=True
        )
        timeout = aiohttp.ClientTimeout(total=30)
        self.session = aiohttp.ClientSession(
            connector=connector,
            timeout=timeout,
            headers={'User-Agent': 'DeFi-Analyzer/1.0'}
        )
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.session:
            await self.session.close()

    async def fetch_protocols_async(self) -> List[Dict]:
        """Async fetch all protocols with error handling and retries"""
        for attempt in range(3):
            try:
                async with self.session.get(self.base_protocols_url) as response:
                    if response.status == 200:
                        data = await response.json()
                        print(f"✅ Fetched {len(data)} protocols")
                        return data
                    else:
                        print(f"⚠️ API returned status {response.status}, attempt {attempt + 1}")
            except Exception as e:
                print(f"❌ Error fetching protocols (attempt {attempt + 1}): {e}")
                if attempt < 2:
                    await asyncio.sleep(2 ** attempt)  # Exponential backoff
        return []

    async def fetch_prices_batch(self, symbols: List[str], batch_size: int = 50) -> Dict:
        """Fetch prices with 24h change data in batches"""
        all_prices = {}
        
        # Process in batches
        for i in range(0, len(symbols), batch_size):
            batch = symbols[i:i + batch_size]
            batch_symbols = ','.join(batch)
            
            for attempt in range(3):
                try:
                    # Add include_24hr_change=true to get price change data
                    url = f"{self.base_prices_url}/{batch_symbols}?include_24hr_change=true"
                    async with self.session.get(url) as response:
                        if response.status == 200:
                            data = await response.json()
                            all_prices.update(data.get("coins", {}))
                            print(f"✅ Fetched prices for batch {i//batch_size + 1}/{(len(symbols)-1)//batch_size + 1}")
                            break
                        else:
                            print(f"⚠️ Prices API returned status {response.status}, attempt {attempt + 1}")
                except Exception as e:
                    print(f"❌ Error fetching prices batch (attempt {attempt + 1}): {e}")
                    if attempt < 2:
                        await asyncio.sleep(1)
            
            # Rate limiting - be nice to the API
            await asyncio.sleep(0.1)
        
        return all_prices

    def save_today_data(self, protocols: List[Dict]) -> str:
        """Save today's data with better error handling"""
        today = str(date.today())
        filename = f"tvl_{today}.json"
        
        try:
            data = {}
            valid_protocols = 0
            
            for p in protocols:
                name = p.get("name", "")
                tvl = p.get("tvl", 0)
                symbol = p.get("symbol", "")
                
                if name and isinstance(tvl, (int, float)):
                    data[name] = {
                        "tvl": float(tvl),
                        "symbol": symbol,
                        "category": p.get("category", ""),
                        "chains": p.get("chains", [])
                    }
                    valid_protocols += 1
            
            with open(filename, "w") as f:
                json.dump(data, f, indent=2)
            
            print(f"💾 Saved {valid_protocols} protocols to {filename}")
            return filename
            
        except Exception as e:
            print(f"❌ Error saving data: {e}")
            return ""

    def load_data(self, filename: str) -> Optional[Dict]:
        """Load data with error handling"""
        try:
            if os.path.exists(filename):
                with open(filename, 'r') as f:
                    return json.load(f)
            return None
        except Exception as e:
            print(f"❌ Error loading {filename}: {e}")
            return None

    def save_to_csv(self, signals: List[Dict], filename: str = None) -> str:
        """Save signals to CSV file for Google Sheets import"""
        if not filename:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"defi_signals_{timestamp}.csv"
        
        try:
            with open(filename, 'w', newline='', encoding='utf-8') as csvfile:
                fieldnames = [
                    'Timestamp', 'Protocol', 'Symbol', 'Category', 
                    'TVL_Change_%', 'Price_Change_24h_%', 'Current_TVL_USD', 'Previous_TVL_USD', 
                    'Token_Price_USD', 'Confidence', 'Trading_Signal', 'Signal_Strength'
                ]
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
                writer.writeheader()
                
                timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                
                for signal in signals:
                    trading_signal = "BULLISH" if signal['tvl_change'] > 0 else "BEARISH"
                    
                    # Enhanced signal strength based on TVL + Price alignment
                    signal_strength = self._calculate_signal_strength(signal)
                    
                    writer.writerow({
                        'Timestamp': timestamp,
                        'Protocol': signal['name'],
                        'Symbol': signal['symbol'],
                        'Category': signal['category'],
                        'TVL_Change_%': signal['tvl_change'],
                        'Price_Change_24h_%': signal.get('price_change_24h', 0),
                        'Current_TVL_USD': signal['today_tvl'],
                        'Previous_TVL_USD': signal['yesterday_tvl'],
                        'Token_Price_USD': signal['price'],
                        'Confidence': signal['confidence'].replace('🔥 ', '').replace('⚡ ', '').replace('💡 ', ''),
                        'Trading_Signal': trading_signal,
                        'Signal_Strength': signal_strength
                    })
            
            print(f"📊 Saved {len(signals)} signals to {filename}")
            return filename
            
        except Exception as e:
            print(f"❌ Error saving to CSV: {e}")
            return ""
    
    def _calculate_signal_strength(self, signal: Dict) -> str:
        """Calculate signal strength based on TVL and price alignment"""
        tvl_change = signal['tvl_change']
        price_change = signal.get('price_change_24h', 0)
        
        # Strong signals: TVL and price move in same direction
        if tvl_change > 10 and price_change > 5:
            return "🚀 VERY_STRONG_BULLISH"
        elif tvl_change < -10 and price_change < -5:
            return "💥 VERY_STRONG_BEARISH"
        elif tvl_change > 5 and price_change > 2:
            return "📈 STRONG_BULLISH"
        elif tvl_change < -5 and price_change < -2:
            return "📉 STRONG_BEARISH"
        # Divergence signals: TVL and price move opposite (interesting opportunities)
        elif tvl_change > 5 and price_change < -2:
            return "🔍 DIVERGENCE_BUY_DIP"
        elif tvl_change < -5 and price_change > 2:
            return "⚠️ DIVERGENCE_SELL_PUMP"
        else:
            return "➡️ NEUTRAL"

    def send_email_alert(self, signals: List[Dict], csv_filename: str = "") -> bool:
        """Send email alert with trading signals"""
        if not self.email_config:
            print("⚠️ Email configuration not provided. Skipping email alert.")
            return False
        
        try:
            # Email configuration
            smtp_server = self.email_config.get('smtp_server', 'smtp.gmail.com')
            smtp_port = self.email_config.get('smtp_port', 587)
            sender_email = self.email_config.get('sender_email')
            sender_password = self.email_config.get('sender_password')  # Use App Password for Gmail
            receiver_email = self.email_config.get('receiver_email')
            
            if not all([sender_email, sender_password, receiver_email]):
                print("❌ Incomplete email configuration")
                return False
            
            # Create message
            message = MIMEMultipart()
            message["From"] = sender_email
            message["To"] = receiver_email
            message["Subject"] = f"🚨 DeFi Trading Signals - {len(signals)} Opportunities Found!"
            
            # Create email body
            body = self._create_email_body(signals)
            message.attach(MIMEText(body, "html"))
            
            # Attach CSV file if exists
            if csv_filename and os.path.exists(csv_filename):
                with open(csv_filename, "rb") as attachment:
                    part = MIMEBase('application', 'octet-stream')
                    part.set_payload(attachment.read())
                    encoders.encode_base64(part)
                    part.add_header(
                        'Content-Disposition',
                        f'attachment; filename= {os.path.basename(csv_filename)}'
                    )
                    message.attach(part)
            
            # Send email
            with smtplib.SMTP(smtp_server, smtp_port) as server:
                server.starttls()
                server.login(sender_email, sender_password)
                server.send_message(message)
            
            print(f"📧 Email alert sent to {receiver_email}")
            return True
            
        except Exception as e:
            print(f"❌ Error sending email: {e}")
            return False
    
    async def send_telegram_alert(self, signals: List[Dict], high_signals_only: bool = True) -> bool:
        """Send Telegram alert for high-confidence signals"""
        if not self.telegram_config:
            print("⚠️ Telegram configuration not provided. Skipping Telegram alert.")
            return False
        
        try:
            bot_token = self.telegram_config.get('8048740398:AAGGA0vpOWo582U30-FT0_Qg2ZEGZPjXvWw')
            chat_id = self.telegram_config.get('7795301865')
            
            if not all([bot_token, chat_id]):
                print("❌ Incomplete Telegram configuration")
                return False
            
            # Filter for high-confidence signals only
            filtered_signals = signals
            if high_signals_only:
                filtered_signals = [s for s in signals if "HIGH" in s['confidence'] or abs(s['tvl_change']) > 20]
            
            if not filtered_signals:
                print("📱 No high-confidence signals for Telegram")
                return True
            
            # Create message
            message = self._create_telegram_message(filtered_signals[:5])  # Top 5 for mobile
            
            # Send via Telegram API
            url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
            payload = {
                'chat_id': chat_id,
                'text': message,
                'parse_mode': 'HTML',
                'disable_web_page_preview': True
            }
            
            async with self.session.post(url, json=payload) as response:
                if response.status == 200:
                    print(f"📱 Telegram alert sent with {len(filtered_signals)} high signals")
                    return True
                else:
                    result = await response.text()
                    print(f"❌ Telegram API error: {response.status} - {result}")
                    return False
                    
        except Exception as e:
            print(f"❌ Error sending Telegram message: {e}")
            return False
    
    def _create_telegram_message(self, signals: List[Dict]) -> str:
        """Create formatted Telegram message"""
        positive_signals = [s for s in signals if s['tvl_change'] > 0]
        negative_signals = [s for s in signals if s['tvl_change'] < 0]
        
        message = f"""🚨 <b>DeFi High-Confidence Signals</b> 🚨
📅 {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}

📊 <b>Summary:</b> {len(positive_signals)} 🚀 | {len(negative_signals)} 📉

<b>🔥 Top Opportunities:</b>
"""
        
        for i, signal in enumerate(signals, 1):
            tvl_emoji = "🚀" if signal['tvl_change'] > 0 else "📉"
            price_emoji = "📈" if signal.get('price_change_24h', 0) > 0 else "📉"
            
            # Alignment check
            tvl_up = signal['tvl_change'] > 0
            price_up = signal.get('price_change_24h', 0) > 0
            alignment = "✅" if tvl_up == price_up else "⚠️"
            
            message += f"""
<b>{i}. {tvl_emoji} {signal['name']} ({signal['symbol']}) {alignment}</b>
├ TVL: {signal['tvl_change']:+.1f}%
├ Price 24h: {signal.get('price_change_24h', 0):+.1f}% {price_emoji}
├ TVL: ${signal['today_tvl']:,.0f}
├ Price: ${signal['price']:.4f}
└ {signal['confidence']}
"""
        
        message += f"""
⚡ <b>Legend:</b>
✅ = Aligned signals (strong)
⚠️ = Diverging (opportunity)
🚀 = TVL increasing
📉 = TVL decreasing

🔔 Only showing HIGH confidence signals
📊 Full analysis in email/CSV
"""
        
        return message

    def _create_email_body(self, signals: List[Dict]) -> str:
        """Create HTML email body with trading signals"""
        positive_signals = [s for s in signals if s['tvl_change'] > 0]
        negative_signals = [s for s in signals if s['tvl_change'] < 0]
        
        html = f"""
        <html>
        <head>
            <style>
                body {{ font-family: Arial, sans-serif; }}
                .header {{ background-color: #2e7d32; color: white; padding: 15px; text-align: center; }}
                .summary {{ background-color: #f5f5f5; padding: 10px; margin: 10px 0; }}
                .signal {{ margin: 10px 0; padding: 10px; border-left: 4px solid #2e7d32; }}
                .bullish {{ border-left-color: #4caf50; }}
                .bearish {{ border-left-color: #f44336; }}
                .high {{ background-color: #ffebee; }}
                .medium {{ background-color: #fff3e0; }}
                .low {{ background-color: #f3e5f5; }}
            </style>
        </head>
        <body>
            <div class="header">
                <h2>🚀 DeFi Trading Signals Alert</h2>
                <p>Generated on {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}</p>
            </div>
            
            <div class="summary">
                <h3>📊 Summary</h3>
                <ul>
                    <li><strong>{len(positive_signals)}</strong> Bullish signals (TVL increasing)</li>
                    <li><strong>{len(negative_signals)}</strong> Bearish signals (TVL decreasing)</li>
                    <li><strong>{len(signals)}</strong> Total opportunities</li>
                </ul>
            </div>
            
            <h3>🔥 Top Trading Signals</h3>
        """
        
        for i, signal in enumerate(signals[:10], 1):  # Top 10
            signal_class = "bullish" if signal['tvl_change'] > 0 else "bearish"
            confidence_class = signal['confidence'].split()[1].lower() if len(signal['confidence'].split()) > 1 else "low"
            change_emoji = "🚀" if signal['tvl_change'] > 0 else "📉"
            price_emoji = "📈" if signal.get('price_change_24h', 0) > 0 else "📉"
            
            # Signal alignment
            tvl_up = signal['tvl_change'] > 0
            price_up = signal.get('price_change_24h', 0) > 0
            alignment = "✅ Aligned" if tvl_up == price_up else "⚠️ Diverging"
            
            html += f"""
            <div class="signal {signal_class} {confidence_class}">
                <h4>{i}. {change_emoji} {signal['name']} ({signal['symbol']}) - {alignment}</h4>
                <p><strong>Category:</strong> {signal['category']}</p>
                <p><strong>TVL Change:</strong> {signal['tvl_change']:+.2f}%</p>
                <p><strong>Price Change 24h:</strong> {signal.get('price_change_24h', 0):+.2f}% {price_emoji}</p>
                <p><strong>Current TVL:</strong> ${signal['today_tvl']:,.0f}</p>
                <p><strong>Token Price:</strong> ${signal['price']:.6f}</p>
                <p><strong>Confidence:</strong> {signal['confidence']}</p>
            </div>
            """
        
        html += """
            <div style="margin-top: 20px; padding: 15px; background-color: #e8f5e8;">
                <p><strong>📋 Next Steps:</strong></p>
                <ul>
                    <li>Review the attached CSV file for complete data</li>
                    <li>Import CSV to Google Sheets for further analysis</li>
                    <li>Verify signals with additional technical analysis</li>
                    <li>Set up price alerts for high-confidence signals</li>
                </ul>
            </div>
            
            <div style="margin-top: 20px; font-size: 12px; color: #666;">
                <p><em>⚠️ This is for informational purposes only. Always do your own research before making trading decisions.</em></p>
            </div>
        </body>
        </html>
        """
        
        return html

    async def analyze_tvl_changes(self, min_tvl: float = 1_000_000, min_change: float = 5.0):
        """Analyze TVL changes with price data"""
        today = str(date.today())
        yesterday = str(date.today() - timedelta(days=1))
        
        today_file = f"tvl_{today}.json"
        yesterday_file = f"tvl_{yesterday}.json"
        
        # Load data
        today_data = self.load_data(today_file)
        yesterday_data = self.load_data(yesterday_file)
        
        if not yesterday_data:
            print("❌ No data for yesterday. Run again tomorrow!")
            return []
        
        if not today_data:
            print("❌ No data for today. Please fetch data first!")
            return []

        print(f"📊 Analyzing TVL changes...")
        
        # Calculate changes and collect symbols
        changes = []
        symbols = []
        
        for name, data in today_data.items():
            today_tvl = data.get("tvl", 0)
            symbol = data.get("symbol", "")
            category = data.get("category", "")
            
            # Skip if TVL is too small
            if today_tvl < min_tvl:
                continue
            
            yesterday_tvl = yesterday_data.get(name, {}).get("tvl", 0)
            
            if yesterday_tvl > 0:
                tvl_change = ((today_tvl - yesterday_tvl) / yesterday_tvl) * 100
            else:
                tvl_change = 0
            
            # Skip if change is too small
            if abs(tvl_change) < min_change:
                continue
            
            if symbol and symbol.strip():
                symbols.append(f"coingecko:{symbol.lower()}")
            
            changes.append({
                'name': name,
                'symbol': symbol,
                'category': category,
                'today_tvl': today_tvl,
                'yesterday_tvl': yesterday_tvl,
                'tvl_change': tvl_change
            })

        print(f"🔍 Found {len(changes)} protocols with significant changes")
        
        # Fetch prices for relevant tokens
        prices = {}
        if symbols:
            print(f"💰 Fetching prices for {len(set(symbols))} unique tokens...")
            prices = await self.fetch_prices_batch(list(set(symbols)))

        # Create trading signals
        signals = []
        for change in changes:
            symbol = change['symbol']
            if not symbol:
                continue
                
            price_key = f"coingecko:{symbol.lower()}"
            price_data = prices.get(price_key, {})
            price = price_data.get("price")
            price_change_24h = price_data.get("price_change_24h", 0)
            
            if price:
                signals.append({
                    'name': change['name'],
                    'symbol': symbol,
                    'category': change['category'],
                    'tvl_change': round(change['tvl_change'], 2),
                    'price_change_24h': round(price_change_24h, 2),
                    'today_tvl': change['today_tvl'],
                    'yesterday_tvl': change['yesterday_tvl'],
                    'price': price,
                    'confidence': self._calculate_confidence(change, price_data)
                })

        # Sort by signal strength and TVL change magnitude
        signals.sort(key=lambda x: (abs(x['tvl_change']) + abs(x.get('price_change_24h', 0))), reverse=True)
        
        # Display results
        self._display_signals(signals)
        
        return signals

    def _calculate_confidence(self, change: Dict, price_data: Dict) -> str:
        """Calculate signal confidence based on various factors"""
        tvl_change = abs(change['tvl_change'])
        tvl_size = change['today_tvl']
        
        if tvl_change > 50 and tvl_size > 10_000_000:
            return "🔥 HIGH"
        elif tvl_change > 20 and tvl_size > 5_000_000:
            return "⚡ MEDIUM"
        else:
            return "💡 LOW"

    def _display_signals(self, signals: List[Dict]):
        """Display trading signals in a formatted way"""
        print("\n" + "="*80)
        print("📈 DEFI TRADING SIGNALS 📈")
        print("="*80)
        
        if not signals:
            print("❌ No significant signals found.")
            return
        
        for i, signal in enumerate(signals[:20], 1):  # Top 20
            change_emoji = "🚀" if signal['tvl_change'] > 0 else "📉"
            price_emoji = "📈" if signal.get('price_change_24h', 0) > 0 else "📉"
            
            # Signal alignment indicator
            tvl_up = signal['tvl_change'] > 0
            price_up = signal.get('price_change_24h', 0) > 0
            alignment = "✅ ALIGNED" if tvl_up == price_up else "⚠️ DIVERGING"
            
            print(f"\n{i:2d}. {change_emoji} {signal['name']} ({signal['symbol']}) {alignment}")
            print(f"    Category: {signal['category']}")
            print(f"    TVL Change: {signal['tvl_change']:+.2f}%")
            print(f"    Price Change 24h: {signal.get('price_change_24h', 0):+.2f}% {price_emoji}")
            print(f"    Current TVL: ${signal['today_tvl']:,.0f}")
            print(f"    Token Price: ${signal['price']:.4f}")
            print(f"    Confidence: {signal['confidence']}")

    async def run_full_analysis(self, min_tvl: float = 1_000_000, min_change: float = 5.0, 
                               send_email: bool = True, save_csv: bool = True, send_telegram: bool = True):
        """Run the complete analysis pipeline with email, CSV export, and Telegram alerts"""
        start_time = time.time()
        
        print("🚀 Starting DeFi TVL Analysis...")
        
        # Fetch fresh protocol data
        protocols = await self.fetch_protocols_async()
        if not protocols:
            print("❌ Failed to fetch protocols data")
            return []
        
        # Save today's data
        self.save_today_data(protocols)
        
        # Analyze changes
        signals = await self.analyze_tvl_changes(min_tvl, min_change)
        
        if not signals:
            print("📧 No signals found - skipping email and export")
            return []
        
        csv_filename = ""
        
        # Save to CSV for Google Sheets
        if save_csv:
            csv_filename = self.save_to_csv(signals)
        
        # Send email alert
        if send_email and self.email_config:
            self.send_email_alert(signals, csv_filename)
        
        # Send Telegram alert (HIGH signals only)
        if send_telegram and self.telegram_config:
            await self.send_telegram_alert(signals, high_signals_only=True)
        
        # Print Google Sheets instructions
        if csv_filename:
            print(f"\n📊 Google Sheets Integration:")
            print(f"1. Open Google Sheets (sheets.google.com)")
            print(f"2. Create a new spreadsheet")
            print(f"3. Go to File > Import > Upload")
            print(f"4. Select the file: {csv_filename}")
            print(f"5. Choose 'Replace spreadsheet' and 'Yes' to convert text to numbers")
        
        elapsed = time.time() - start_time
        print(f"\n⏱️ Analysis completed in {elapsed:.2f} seconds")
        
        return signals

# ========== Configuration Setup ==========
def create_config():
    """Create configuration for email and other settings"""
    config = {
        'email': {
            'smtp_server': 'smtp.gmail.com',  # Gmail SMTP
            'smtp_port': 587,
            'sender_email': 'your_email@gmail.com',  # Your Gmail address
            'sender_password': 'your_app_password',  # Gmail App Password (not regular password!)
            'receiver_email': 'receiver@gmail.com'  # Where to send alerts
        },
        'google_sheets': {
            # Future: Google Sheets API integration
            'sheet_id': 'your_sheet_id',
            'worksheet_name': 'DeFi_Signals'
        }
    }
    return config

# ========== Main Execution Functions ==========
async def main_with_alerts():
    """Main function with email alerts and CSV export"""
    
    # CONFIGURE YOUR EMAIL HERE
    config = {
        'email': {
            'smtp_server': 'smtp.gmail.com',
            'smtp_port': 587,
            'sender_email': 'YOUR_EMAIL@gmail.com',        # Replace with your Gmail
            'sender_password': 'YOUR_APP_PASSWORD',         # Replace with Gmail App Password
            'receiver_email': 'RECEIVER_EMAIL@gmail.com'   # Replace with receiver email
        }
    }
    
    async with DeFiAnalyzer(config) as analyzer:
        signals = await analyzer.run_full_analysis(
            min_tvl=500_000,      # Minimum TVL threshold
            min_change=3.0,       # Minimum change percentage  
            send_email=True,      # Send email alerts
            save_csv=True,        # Save CSV for Google Sheets
            send_telegram=True    # Send Telegram alerts (HIGH signals only)
        )
        return signals

async def main_no_email():
    """Main function without email (just CSV export)"""
    async with DeFiAnalyzer() as analyzer:
        signals = await analyzer.run_full_analysis(
            min_tvl=1_000_000,
            min_change=5.0,
            send_email=False,
            save_csv=True
        )
        return signals

if __name__ == "__main__":
    # Choose your preferred mode:
    
    # With email alerts (configure email settings above)
    asyncio.run(main_with_alerts())
    
    # Or without email (just CSV export)
    # asyncio.run(main_no_email())