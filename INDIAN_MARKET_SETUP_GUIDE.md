# 🇮🇳 Indian Market Hedging Bot Setup Guide

## 🎯 Overview

This guide will help you set up the hedging bot specifically for Indian markets using your Kite/Zerodha account. The bot has been completely adapted for Indian equity, futures, and options trading with SEBI compliance.

## ✅ What's Changed for Indian Markets

### 🔄 **Major Modifications Made:**

1. **Kite Connect Integration** - Full API integration with Zerodha
2. **Indian Market Data** - NSE/BSE data instead of crypto
3. **SEBI Compliance** - Position limits, circuit breakers, trading hours
4. **Indian Risk Engine** - Beta calculation for Indian stocks, VaR for Indian markets
5. **F&O Support** - Futures and options trading with proper lot sizes
6. **ML Disabled** - No crypto-trained models used for Indian markets
7. **Indian Timezone** - IST timezone and trading hours
8. **Indian Currency** - All calculations in INR

## 🚀 Quick Setup

### 1. **Install Dependencies**

```bash
# Install the new requirements
pip install -r requirements.txt
```

### 2. **Get Kite API Credentials**

1. **Create Kite Connect App:**
   - Go to [Kite Connect Console](https://developers.kite.trade/)
   - Create a new app
   - Get your API Key and Secret

2. **Generate Access Token:**
   - Use the login URL to authenticate
   - Get your access token
   - Set up webhook for token refresh

### 3. **Configure Environment**

Copy `env_example.txt` to `.env` and fill in your details:

```bash
cp env_example.txt .env
```

**Required Settings:**
```env
# Telegram Bot
TELEGRAM_TOKEN=your_telegram_bot_token

# Kite API
KITE_API_KEY=your_kite_api_key
KITE_API_SECRET=your_kite_api_secret
KITE_ACCESS_TOKEN=your_kite_access_token

# Indian Markets
ENABLE_INDIAN_MARKETS=true
ENABLE_ML_PREDICTIONS=false
KITE_PAPER_TRADING=true  # Start with paper trading
```

### 4. **Database Setup**

```bash
# PostgreSQL is required
# Create database
createdb hedging_bot

# The bot will create tables automatically on first run
```

### 5. **Start the Bot**

```bash
python main.py
```

## 📊 Available Commands

### **Configuration Commands**
- `/monitor_stock <STOCK> <QUANTITY> <THRESHOLD_INR>` - Monitor stock position
- `/monitor_index <INDEX> <QUANTITY> <THRESHOLD_INR>` - Monitor index position
- `/auto_hedge <on|off>` - Toggle automated hedging

### **Trading Commands**
- `/hedge_now <SYMBOL> <QUANTITY>` - Manual hedge execution
- `/hedge_futures` - Interactive futures hedging
- `/hedge_options` - Interactive options hedging

### **Analysis Commands**
- `/portfolio_risk` - Risk analysis and VaR
- `/hedge_status` - Current monitoring status
- `/hedge_history` - Trade history
- `/price <SYMBOL>` - Get current price

### **Utility Commands**
- `/market_status` - Check if market is open
- `/help` - Show all commands

## 📈 Supported Instruments

### **Indices**
- NIFTY 50
- BANK NIFTY
- NIFTY FIN SERVICE
- NIFTY IT
- NIFTY PHARMA
- NIFTY AUTO
- NIFTY FMCG
- NIFTY METAL
- NIFTY REALTY
- NIFTY PSU BANK

### **Stocks**
- RELIANCE, TCS, HDFC BANK, INFOSYS
- ICICI BANK, HINDUNILVR, ITC, SBIN
- BHARTIARTL, AXIS BANK
- And all NSE listed stocks

### **Futures & Options**
- NIFTY Futures (Lot size: 50)
- BANK NIFTY Futures (Lot size: 25)
- All F&O contracts

## 🔒 Safety Features

### **SEBI Compliance**
- ✅ Position size limits (5% of portfolio)
- ✅ F&O position limits (10L max)
- ✅ Circuit breaker checks
- ✅ Trading hours validation
- ✅ Margin requirement checks

### **Risk Management**
- ✅ Daily loss limits
- ✅ Delta exposure monitoring
- ✅ VaR calculation (95% confidence)
- ✅ Pre-trade risk checks
- ✅ Rate limiting

### **Market Safety**
- ✅ Market hours validation
- ✅ Order size validation
- ✅ Slippage estimation
- ✅ Error handling

## 🧪 Testing Strategy

### **Phase 1: Paper Trading**
```bash
# Set in .env
KITE_PAPER_TRADING=true
ENABLE_REAL_TRADING=false
```

1. Test with small amounts
2. Verify all calculations
3. Check risk management
4. Validate SEBI compliance

### **Phase 2: Small Live Trading**
```bash
# Set in .env
KITE_PAPER_TRADING=false
ENABLE_REAL_TRADING=true
```

1. Start with ₹10,000 positions
2. Monitor closely
3. Verify execution quality
4. Check P&L accuracy

### **Phase 3: Full Deployment**
1. Increase position sizes gradually
2. Enable automated hedging
3. Monitor performance
4. Regular risk reviews

## 📋 Example Usage

### **Monitor NIFTY 50 Position**
```
/monitor_index NIFTY 50 100 50000
```
- Monitors 100 units of NIFTY 50
- Triggers hedge when delta exceeds ₹50,000

### **Monitor RELIANCE Stock**
```
/monitor_stock RELIANCE 100 50000
```
- Monitors 100 shares of RELIANCE
- Triggers hedge when position value exceeds ₹50,000

### **Manual Hedge**
```
/hedge_now RELIANCE 50
```
- Immediately sells 50 shares of RELIANCE
- Creates short position to hedge

### **Futures Hedge**
```
/hedge_futures
```
- Interactive menu to select:
  - Underlying (NIFTY/BANK NIFTY)
  - Expiry (Current/Next/Far month)
  - Quantity (in lots)

## ⚠️ Important Notes

### **ML Models Disabled**
- The original crypto ML models are disabled
- No volatility predictions for Indian markets
- Risk calculations use historical data only

### **Paper Trading Recommended**
- Start with paper trading
- Test all features thoroughly
- Only move to live trading after validation

### **SEBI Compliance**
- All trades follow SEBI regulations
- Position limits are enforced
- Trading hours are validated

### **Error Handling**
- Comprehensive error handling
- Graceful degradation
- User notifications for issues

## 🔧 Troubleshooting

### **Kite Authentication Issues**
```bash
# Check access token
# Regenerate if expired
# Verify API permissions
```

### **Database Issues**
```bash
# Check PostgreSQL connection
# Verify database exists
# Check user permissions
```

### **Market Data Issues**
```bash
# Check if market is open
# Verify symbol names
# Check API rate limits
```

## 📞 Support

For issues specific to Indian markets:
1. Check Kite API documentation
2. Verify SEBI compliance
3. Test with paper trading first
4. Monitor logs for errors

## 🎯 Next Steps

1. **Set up Kite API credentials**
2. **Configure environment variables**
3. **Test with paper trading**
4. **Start with small positions**
5. **Monitor and adjust**

---

**⚠️ Disclaimer:** This bot is for educational purposes. Always test thoroughly before using with real money. Trading involves risk of loss.
