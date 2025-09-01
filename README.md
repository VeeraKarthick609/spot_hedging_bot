
# 🤖 Crypto Hedging Bot

A sophisticated automated hedging bot for cryptocurrency markets with real-time risk management, multi-exchange support, and advanced analytics.

## 🎯 Features

### 🔄 **Automated Hedging**
- **Real-time Delta Hedging** - Automatically hedges spot positions with perpetual futures
- **Options Hedging** - Advanced options strategies (Iron Condor, Straddle, etc.)
- **Smart Order Routing** - Finds best execution across multiple exchanges
- **Risk Limits** - Configurable position size and loss limits

### 📊 **Risk Management**
- **Dynamic Beta Calculation** - Real-time hedge ratio optimization
- **Portfolio Greeks** - Delta, Gamma, Vega, Theta monitoring
- **VaR Analysis** - Value at Risk calculations with historical simulation
- **Stress Testing** - Scenario-based portfolio impact analysis
- **ML-Powered Volatility** - GARCH model for volatility forecasting

### 🏢 **Multi-Exchange Support**
- **Bybit** - Spot and perpetual futures trading
- **Deribit** - Options trading with advanced strategies
- **OKX** - Smart order routing and liquidity aggregation

### 📈 **Analytics & Reporting**
- **Real-time Portfolio Tracking** - Live P&L and risk metrics
- **Hedge History** - Complete audit trail of all trades
- **Performance Analytics** - Sharpe ratio, drawdown analysis
- **Export Capabilities** - PDF reports and data export

### 🔒 **Safety Features**
- **Pre-trade Risk Checks** - Position size and loss limit validation
- **Rate Limiting** - Exchange API protection
- **Error Handling** - Comprehensive error recovery
- **Paper Trading** - Test strategies without real money

## 🚀 Quick Setup

### 1. **Install Dependencies**
```bash
pip install -r requirements.txt
```

### 2. **Configure Environment**
```bash
cp env_example.txt .env
# Edit .env with your API keys and settings
```

### 3. **Get Exchange API Keys**

#### **Bybit** (Required for spot/perpetual)
1. Go to [Bybit](https://www.bybit.com/)
2. Create account and enable API access
3. Generate API key with trading permissions
4. Add to `.env`:
   ```env
   BYBIT_API_KEY=your_api_key
   BYBIT_SECRET=your_secret
   BYBIT_TESTNET=true  # Start with testnet
   ```

#### **Deribit** (Required for options)
1. Go to [Deribit](https://www.deribit.com/)
2. Create account and verify identity
3. Generate API key with trading permissions
4. Add to `.env`:
   ```env
   DERIBIT_API_KEY=your_api_key
   DERIBIT_SECRET=your_secret
   DERIBIT_TESTNET=true
   ```

#### **OKX** (Optional for smart routing)
1. Go to [OKX](https://www.okx.com/)
2. Create account and enable API access
3. Generate API key with trading permissions
4. Add to `.env`:
   ```env
   OKX_API_KEY=your_api_key
   OKX_SECRET=your_secret
   OKX_PASSPHRASE=your_passphrase
   OKX_TESTNET=true
   ```

### 4. **Setup Telegram Bot**
1. Message [@BotFather](https://t.me/botfather) on Telegram
2. Create new bot with `/newbot`
3. Get your bot token
4. Add to `.env`:
   ```env
   TELEGRAM_TOKEN=your_bot_token
   ```

### 5. **Run the Bot**
```bash
python main.py
```

## 📱 Available Commands

### **Core Commands**
- `/start` - Initialize bot and show welcome message
- `/help` - Show all available commands
- `/monitor <asset>` - Start monitoring an asset (e.g., `/monitor BTC`)
- `/stop_monitoring` - Stop all monitoring

### **Hedging Commands**
- `/hedge_now` - Manually trigger immediate hedge
- `/hedge_options` - Interactive options hedging
- `/auto_hedge` - Enable/disable automatic hedging
- `/hedge_status` - Show current hedging status

### **Risk Management**
- `/portfolio_risk` - Show portfolio risk metrics
- `/stress_test` - Run stress test scenarios
- `/adjust_threshold` - Adjust delta/VaR thresholds
- `/set_large_trade_limit` - Set large trade alerts

### **Analytics**
- `/price <symbol>` - Get current price
- `/hedge_history` - Show recent hedge actions
- `/chart` - Generate portfolio performance chart
- `/export_data` - Export trading data

## 🎯 Supported Instruments

### **Spot Trading**
- BTC/USDT, ETH/USDT, and other major pairs
- Real-time price monitoring
- Position tracking

### **Perpetual Futures**
- BTC/USDT:USDT, ETH/USDT:USDT
- Dynamic hedge ratio calculation
- Cross-exchange liquidity

### **Options**
- BTC and ETH options on Deribit
- Multiple expiry dates
- Advanced strategies:
  - **Iron Condor** - Neutral strategy with defined risk
  - **Straddle** - Volatility play
  - **Covered Call** - Income generation
  - **Protective Put** - Downside protection

## 🔒 Safety Features

### **Risk Limits**
- **Position Size Limits** - Maximum position size per asset
- **Daily Loss Limits** - Maximum daily loss threshold
- **Slippage Protection** - Maximum acceptable slippage
- **Rate Limiting** - Exchange API protection

### **Pre-trade Checks**
- Portfolio risk validation
- Margin requirement checks
- Order size validation
- Market condition assessment

### **Error Handling**
- Automatic retry on failed orders
- Graceful degradation on exchange issues
- Comprehensive error logging
- Admin alerts for critical issues

## 🧪 Testing Strategy

### **1. Paper Trading**
- Start with `BYBIT_TESTNET=true`
- Test all strategies without real money
- Validate risk management logic

### **2. Small Position Testing**
- Use minimal position sizes
- Test with small amounts first
- Gradually increase position sizes

### **3. Strategy Validation**
- Backtest historical performance
- Validate risk calculations
- Test edge cases and error scenarios

## 📊 Example Usage

### **Basic Monitoring**
```
/monitor BTC
✅ Now monitoring BTC/USDT
📊 Current price: $43,250
📈 24h change: +2.5%
```

### **Options Hedging**
```
/hedge_options
📅 Select expiry: 30DEC23, 26JAN24, 23FEB24
🎯 Select strategy: Iron Condor, Straddle, Covered Call
💰 Select strike: 40K, 42K, 44K, 46K
📊 Confirm hedge: Buy 2 contracts @ $1,250
```

### **Risk Analysis**
```
/portfolio_risk
📊 Portfolio Risk Metrics:
💰 Total Value: $125,000
📈 Delta: -$2,500 (Hedged)
📉 Gamma: $150
📊 Vega: $800
⏰ Theta: -$50/day
🎯 VaR (95%): $3,200
```

## 🚨 Important Notes

### **Risk Disclaimer**
- This bot involves real money trading
- Cryptocurrency markets are highly volatile
- Past performance doesn't guarantee future results
- Always start with paper trading

### **Security**
- Never share your API keys
- Use testnet for initial testing
- Monitor bot activity regularly
- Keep API keys secure

### **Best Practices**
- Start with small position sizes
- Test thoroughly before live trading
- Monitor bot performance daily
- Have backup plans for technical issues

## 🛠️ Development

### **Architecture**
- **Modular Design** - Separate modules for data, execution, risk
- **Async/Await** - Non-blocking operations
- **Database Integration** - PostgreSQL for data persistence
- **Monitoring** - Prometheus metrics and Sentry error tracking

### **Key Components**
- `services/data_fetcher.py` - Multi-exchange data fetching
- `services/execution_engine.py` - Order execution and routing
- `core/risk_engine.py` - Risk calculations and ML models
- `bot/handlers.py` - Telegram command handlers
- `database.py` - Data persistence and audit trail

## 📞 Support

- **Documentation** - Check the code comments and docstrings
- **Issues** - Report bugs on GitHub
- **Telegram** - Message the bot for help
- **Logs** - Check `bot_activity.log` for detailed information

## 📄 License

This project is for educational purposes. Use at your own risk.

---

**⚠️ Warning: Trading cryptocurrencies involves substantial risk. Only trade with money you can afford to lose.**
