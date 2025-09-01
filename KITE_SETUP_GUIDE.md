# Kite API Setup Guide

This guide will help you obtain your Kite Connect API credentials for the hedging bot.

## Prerequisites

- Active Kite/Zerodha trading account
- Kite Web access
- Python installed on your system

## Method 1: Automated Setup (Recommended)

1. **Install dependencies** (if not already done):
   ```bash
   pip install kiteconnect
   ```

2. **Run the setup script**:
   ```bash
   python scripts/get_kite_token.py
   ```

3. **Follow the interactive prompts**:
   - Enter your API Key and Secret
   - The script will open your browser for login
   - Copy the request_token from the URL
   - Paste it back in the terminal

4. **The script will automatically**:
   - Generate your access token
   - Save credentials to `.env` file
   - Set up basic configuration

## Method 2: Manual Setup

### Step 1: Get API Key and Secret

1. **Log into Kite Web**: https://kite.zerodha.com/
2. **Go to API Settings**: Click your User ID → API
3. **Create New API Key**:
   - API Name: "Hedging Bot"
   - Redirect URL: `http://localhost:8080/login`
   - Note down the API Key and Secret

### Step 2: Generate Access Token

1. **Visit the login URL**:
   ```
   https://kite.zerodha.com/connect/login?api_key=YOUR_API_KEY&v=3
   ```
   Replace `YOUR_API_KEY` with your actual API key

2. **Log in with your Kite credentials**

3. **Copy the request_token** from the redirect URL

4. **Use Python to generate access token**:
   ```python
   from kiteconnect import KiteConnect
   
   kite = KiteConnect(api_key="YOUR_API_KEY")
   data = kite.generate_session("YOUR_REQUEST_TOKEN", api_secret="YOUR_API_SECRET")
   access_token = data["access_token"]
   print(f"Access Token: {access_token}")
   ```

### Step 3: Create .env File

Create a `.env` file in your project root with:

```env
# Kite Connect API Credentials
KITE_API_KEY=your_api_key_here
KITE_API_SECRET=your_api_secret_here
KITE_ACCESS_TOKEN=your_access_token_here

# Bot Settings
KITE_PAPER_TRADING=true
ENABLE_INDIAN_MARKETS=true
ENABLE_ML_PREDICTIONS=false

# Telegram Bot (if using)
TELEGRAM_BOT_TOKEN=your_telegram_bot_token
TELEGRAM_CHAT_ID=your_chat_id

# Database
DATABASE_URL=sqlite:///hedging_bot.db
```

## Important Notes

### 🔒 Security
- **Never commit your `.env` file** to version control
- **Keep your API credentials secure**
- **Use paper trading first** (`KITE_PAPER_TRADING=true`)

### ⏰ Token Expiry
- Access tokens expire daily at midnight IST
- You'll need to regenerate tokens daily for live trading
- For development, tokens last longer

### 📱 Two-Factor Authentication
- If you have 2FA enabled, you'll need to enter your TOTP during login
- The bot will handle this automatically

### 🧪 Paper Trading
- **Always start with paper trading** (`KITE_PAPER_TRADING=true`)
- Test thoroughly before switching to live trading
- Paper trading uses virtual money and doesn't affect your real portfolio

## Testing Your Setup

1. **Run the bot**:
   ```bash
   python main.py
   ```

2. **Send Telegram commands**:
   - `/start` - Check if bot is running
   - `/market_status` - Check market status
   - `/price NIFTY 50` - Get index price

3. **Check logs** for any authentication errors

## Troubleshooting

### Common Issues

1. **"Invalid API Key"**
   - Double-check your API key and secret
   - Ensure you're using the correct credentials

2. **"Access Token Expired"**
   - Regenerate your access token
   - Tokens expire daily at midnight IST

3. **"Market Closed"**
   - Indian markets are open 9:15 AM - 3:30 PM IST (Mon-Fri)
   - Use paper trading for testing outside market hours

4. **"Permission Denied"**
   - Ensure your API key has trading permissions
   - Check if you're using paper trading mode

### Getting Help

- **Kite Connect Documentation**: https://kite.trade/docs/connect/v3/
- **Zerodha Support**: https://support.zerodha.com/
- **Bot Logs**: Check `bot_activity.log` for detailed error messages

## Next Steps

Once your credentials are set up:

1. **Test with paper trading** first
2. **Monitor the bot** for a few days
3. **Review hedge history** and performance
4. **Switch to live trading** only after thorough testing

Remember: **Start small and test thoroughly!** 🚀
