# 🚀 Crypto Exchange Setup Guide

This guide will help you set up the hedging bot with cryptocurrency exchanges for free trading.

## 🎯 Why Crypto Exchanges?

- **✅ Completely Free** - No monthly fees or credits required
- **✅ 24/7 Trading** - Trade anytime, day or night
- **✅ High Liquidity** - Major exchanges have excellent liquidity
- **✅ Advanced Features** - Options, futures, and spot trading
- **✅ Global Markets** - Access to worldwide crypto markets

## 📋 Prerequisites

- Python 3.11+ installed
- Telegram account
- Basic understanding of cryptocurrency trading

## 🚀 Quick Setup

### 1. **Install Dependencies**
```bash
pip install -r requirements.txt
```

### 2. **Get Exchange API Keys**

#### **Bybit** (Required for spot/perpetual)
1. Go to [Bybit](https://www.bybit.com/)
2. Create account and complete KYC
3. Go to **API Management** → **Create New Key**
4. Enable permissions:
   - ✅ **Read** (required)
   - ✅ **Trade** (required for hedging)
   - ✅ **Transfer** (optional)
5. **Save your API Key and Secret**

#### **Deribit** (Required for options)
1. Go to [Deribit](https://www.deribit.com/)
2. Create account and verify identity
3. Go to **Account** → **API** → **Create New Key**
4. Enable permissions:
   - ✅ **Read** (required)
   - ✅ **Trade** (required for options)
5. **Save your API Key and Secret**

#### **OKX** (Optional for smart routing)
1. Go to [OKX](https://www.okx.com/)
2. Create account and complete KYC
3. Go to **API Management** → **Create API Key**
4. Enable permissions:
   - ✅ **Read** (required)
   - ✅ **Trade** (required)
5. **Save your API Key, Secret, and Passphrase**

### 3. **Setup Telegram Bot**
1. Message [@BotFather](https://t.me/botfather) on Telegram
2. Send `/newbot` and follow instructions
3. Choose a name and username for your bot
4. **Save your bot token**

### 4. **Configure Environment**
```bash
cp env_example.txt .env
```

Edit `.env` with your credentials:
```env
# Telegram Bot
TELEGRAM_TOKEN=your_telegram_bot_token_here

# Environment Settings
ENVIRONMENT=development
DEBUG=false
ENABLE_REAL_TRADING=false  # Start with false for safety
ENABLE_ML_PREDICTIONS=true

# Bybit API
BYBIT_API_KEY=your_bybit_api_key_here
BYBIT_SECRET=your_bybit_secret_here
BYBIT_TESTNET=true  # Start with testnet

# Deribit API
DERIBIT_API_KEY=your_deribit_api_key_here
DERIBIT_SECRET=your_deribit_secret_here
DERIBIT_TESTNET=true  # Start with testnet

# OKX API (Optional)
OKX_API_KEY=your_okx_api_key_here
OKX_SECRET=your_okx_secret_here
OKX_PASSPHRASE=your_okx_passphrase_here
OKX_TESTNET=true

# Trading Settings
MAX_POSITION_SIZE_USD=100000.0
MAX_DAILY_LOSS_USD=5000.0
MAX_SLIPPAGE_PCT=0.5
MIN_ORDER_SIZE_USD=10.0
MAX_ORDERS_PER_MINUTE=10
DEFAULT_DELTA_THRESHOLD_USD=1000.0
DEFAULT_VAR_THRESHOLD_USD=5000.0
```

### 5. **Run the Bot**
```bash
python main.py
```

## 🧪 Testing Strategy

### **Phase 1: Testnet Testing**
- Use `BYBIT_TESTNET=true` and `DERIBIT_TESTNET=true`
- Test all features with virtual money
- Validate risk management logic
- Test for 1-2 weeks minimum

### **Phase 2: Small Position Testing**
- Switch to live trading with `ENABLE_REAL_TRADING=true`
- Use minimal position sizes ($10-100)
- Test with small amounts first
- Monitor closely for 1-2 weeks

### **Phase 3: Gradual Scaling**
- Increase position sizes gradually
- Monitor performance and risk metrics
- Scale up only after consistent success

## 📱 Available Commands

### **Core Commands**
- `/start` - Initialize bot and show welcome message
- `/help` - Show all available commands
- `/monitor_risk <asset> <size> <threshold>` - Start monitoring (e.g., `/monitor_risk BTC 1.0 1000`)
- `/stop_monitoring` - Stop all monitoring

### **Hedging Commands**
- `/hedge_options` - Interactive options hedging
- `/auto_hedge <on|off>` - Enable/disable automatic hedging
- `/hedge_status` - Show current hedging status

### **Risk Management**
- `/portfolio_risk` - Show portfolio risk metrics
- `/stress_test` - Run stress test scenarios
- `/adjust_threshold` - Adjust delta/VaR thresholds

### **Analytics**
- `/price <symbol>` - Get current price (e.g., `/price BTC/USDT`)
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

## 📊 Example Usage

### **Basic Monitoring**
```
/monitor_risk BTC 1.0 1000
✅ Now monitoring BTC/USDT
📊 Position size: 1.0 BTC
🎯 Delta threshold: $1,000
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
- Always start with testnet and small amounts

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

## 🛠️ Troubleshooting

### **Common Issues**

1. **"Invalid API Key"**
   - Double-check your API key and secret
   - Ensure you're using the correct testnet/live keys
   - Verify API permissions are enabled

2. **"Insufficient Funds"**
   - Check your account balance
   - Ensure you have enough margin for positions
   - Verify testnet vs live account

3. **"Market Closed"**
   - Crypto markets are 24/7, so this shouldn't happen
   - Check if the exchange is experiencing issues
   - Verify your API permissions

4. **"Rate Limit Exceeded"**
   - The bot includes rate limiting protection
   - Wait a few minutes and try again
   - Check exchange status

### **Getting Help**
- **Exchange Support**: Check exchange documentation
- **Bot Logs**: Check `bot_activity.log` for detailed information
- **Telegram**: Message the bot for help

## 📈 Next Steps

Once your bot is running:

1. **Test with testnet** for 1-2 weeks
2. **Validate all features** work correctly
3. **Start with small live positions**
4. **Monitor performance** and adjust settings
5. **Scale up gradually** as you gain confidence

## 🎉 Success!

You now have a fully functional crypto hedging bot that:
- ✅ **Costs nothing** to run
- ✅ **Trades 24/7** on global markets
- ✅ **Manages risk** automatically
- ✅ **Provides analytics** and reporting
- ✅ **Supports advanced strategies** like options

**Happy trading! 🚀**

---

**⚠️ Warning: Trading cryptocurrencies involves substantial risk. Only trade with money you can afford to lose.**
