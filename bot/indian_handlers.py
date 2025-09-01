import os
import json
import logging
from telegram import InputFile, Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import ContextTypes, ConversationHandler
from telegram.constants import ParseMode
import asyncio
from telegram.ext import ConversationHandler, CallbackQueryHandler
from datetime import datetime
import pytz

# Import our Indian market services
from services.kite_data_fetcher import kite_data_fetcher
from services.kite_execution_engine import kite_execution_engine, KiteOrderRequest, OrderType, ProductType
from core.indian_risk_engine import indian_risk_engine_instance
from database import db_manager
from utils.pdf_generator import create_report_pdf
import pandas as pd
from reporting import reporting_manager
from config import settings

log = logging.getLogger(__name__)

# --- Indian Market Conversation States ---
SELECT_STOCK, SELECT_INDEX, SELECT_QUANTITY, CONFIRM_HEDGE = range(4)
ADJUST_DELTA, ADJUST_VAR = range(10, 12)
SELECT_FUTURES_EXPIRY, SELECT_OPTIONS_STRATEGY = range(20, 22)

async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Sends welcome message for Indian markets."""
    user = update.effective_user
    help_text = (
        f"👋 Hello {user.first_name}! Welcome to the **Indian Market Hedging Bot**.\n\n"
        "**CONFIGURATION**\n"
        "`/monitor_stock <STOCK> <QUANTITY> <THRESHOLD_INR>` - Start monitoring a stock position.\n"
        "`/monitor_index <INDEX> <QUANTITY> <THRESHOLD_INR>` - Start monitoring an index position.\n"
        "`/auto_hedge <on|off>` - Toggle fully automated hedging.\n"
        "`/stop_monitoring` - Stop all monitoring.\n\n"
        "**ACTIONS & REPORTING**\n"
        "`/hedge_now <STOCK/INDEX> <QUANTITY>` - Manually trigger a hedge.\n"
        "`/hedge_futures` - Start futures hedging.\n"
        "`/hedge_options` - Start options hedging.\n"
        "`/hedge_status` - View your current settings.\n"
        "`/hedge_history` - View recent hedge actions.\n"
        "`/portfolio_risk` - Get a VaR and risk report.\n\n"
        "**UTILITIES**\n"
        "`/price <symbol>` - Get current price.\n"
        "`/market_status` - Check if market is open.\n"
        "`/help` - Show this message."
    )
    await update.message.reply_text(help_text, parse_mode=ParseMode.MARKDOWN)

async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await start_command(update, context)

async def market_status_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Check if Indian market is currently open."""
    is_open = kite_data_fetcher.is_market_open()
    current_time = datetime.now(pytz.timezone('Asia/Kolkata'))
    
    status_text = (
        f"**📊 Market Status**\n\n"
        f"**Current Time (IST):** `{current_time.strftime('%H:%M:%S')}`\n"
        f"**Market Status:** {'🟢 OPEN' if is_open else '🔴 CLOSED'}\n"
        f"**Trading Hours:** `09:15 AM - 03:30 PM IST`\n"
        f"**Days:** `Monday - Friday`"
    )
    
    await update.message.reply_text(status_text, parse_mode=ParseMode.MARKDOWN)

async def price_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Get current price for a symbol."""
    try:
        if len(context.args) < 1:
            await update.message.reply_text("❌ Usage: `/price <SYMBOL>`\n\nExamples:\n`/price NIFTY 50`\n`/price RELIANCE`\n`/price BANK NIFTY`")
            return
        
        symbol = " ".join(context.args).upper()
        
        # Check if it's an index
        if symbol in kite_data_fetcher.indices:
            price = await kite_data_fetcher.get_index_price(symbol)
            symbol_type = "Index"
        else:
            # Assume it's a stock
            price = await kite_data_fetcher.get_stock_price(symbol)
            symbol_type = "Stock"
        
        if price:
            price_text = (
                f"**💰 {symbol_type} Price**\n\n"
                f"**Symbol:** `{symbol}`\n"
                f"**Price:** `₹{price:,.2f}`\n"
                f"**Time:** `{datetime.now(pytz.timezone('Asia/Kolkata')).strftime('%H:%M:%S IST')}`"
            )
            await update.message.reply_text(price_text, parse_mode=ParseMode.MARKDOWN)
        else:
            await update.message.reply_text(f"❌ Could not fetch price for {symbol}")
            
    except Exception as e:
        log.error(f"Error in price command: {e}")
        await update.message.reply_text("❌ Error fetching price. Please try again.")

async def monitor_stock_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Start monitoring a stock position."""
    try:
        if len(context.args) < 3:
            await update.message.reply_text(
                "❌ Usage: `/monitor_stock <STOCK> <QUANTITY> <THRESHOLD_INR>`\n\n"
                "Example: `/monitor_stock RELIANCE 100 50000`\n"
                "This will monitor 100 shares of RELIANCE with ₹50,000 threshold."
            )
            return
        
        stock = context.args[0].upper()
        quantity = int(context.args[1])
        threshold = float(context.args[2])
        
        # Validate stock exists
        current_price = await kite_data_fetcher.get_stock_price(stock)
        if not current_price:
            await update.message.reply_text(f"❌ Could not fetch price for {stock}. Please check the symbol.")
            return
        
        # Calculate position value
        position_value = quantity * current_price
        
        # Store position in database
        position_data = {
            'asset': stock,
            'spot_symbol': stock,
            'perp_symbol': f"{stock}FUT",  # Placeholder for futures
            'size': quantity,
            'delta_threshold': threshold,
            'var_threshold': threshold * 2,  # 2x threshold for VaR
            'auto_hedge_enabled': 0,  # Start with manual mode
            'hedge_ratio': 1.0
        }
        
        db_manager.upsert_position(update.effective_chat.id, position_data)
        
        status_text = (
            f"✅ **Stock Monitoring Started**\n\n"
            f"**Stock:** `{stock}`\n"
            f"**Quantity:** `{quantity:,}` shares\n"
            f"**Current Price:** `₹{current_price:,.2f}`\n"
            f"**Position Value:** `₹{position_value:,.2f}`\n"
            f"**Delta Threshold:** `₹{threshold:,.2f}`\n"
            f"**Auto-Hedge:** `OFF` (use `/auto_hedge on` to enable)"
        )
        
        await update.message.reply_text(status_text, parse_mode=ParseMode.MARKDOWN)
        
    except ValueError:
        await update.message.reply_text("❌ Invalid quantity or threshold. Please use numbers.")
    except Exception as e:
        log.error(f"Error in monitor_stock command: {e}")
        await update.message.reply_text("❌ Error setting up monitoring. Please try again.")

async def monitor_index_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Start monitoring an index position."""
    try:
        if len(context.args) < 3:
            await update.message.reply_text(
                "❌ Usage: `/monitor_index <INDEX> <QUANTITY> <THRESHOLD_INR>`\n\n"
                "Example: `/monitor_index NIFTY 50 100 50000`\n"
                "This will monitor 100 units of NIFTY 50 with ₹50,000 threshold."
            )
            return
        
        index = " ".join(context.args[:-2]).upper()
        quantity = int(context.args[-2])
        threshold = float(context.args[-1])
        
        # Validate index exists
        if index not in kite_data_fetcher.indices:
            await update.message.reply_text(
                f"❌ Invalid index: {index}\n\n"
                f"Available indices:\n" + 
                "\n".join([f"• {idx}" for idx in kite_data_fetcher.indices.keys()])
            )
            return
        
        current_price = await kite_data_fetcher.get_index_price(index)
        if not current_price:
            await update.message.reply_text(f"❌ Could not fetch price for {index}.")
            return
        
        # Calculate position value
        position_value = quantity * current_price
        
        # Store position in database
        position_data = {
            'asset': index,
            'spot_symbol': index,
            'perp_symbol': f"{index}FUT",  # Placeholder for futures
            'size': quantity,
            'delta_threshold': threshold,
            'var_threshold': threshold * 2,
            'auto_hedge_enabled': 0,
            'hedge_ratio': 1.0
        }
        
        db_manager.upsert_position(update.effective_chat.id, position_data)
        
        status_text = (
            f"✅ **Index Monitoring Started**\n\n"
            f"**Index:** `{index}`\n"
            f"**Quantity:** `{quantity:,}` units\n"
            f"**Current Price:** `₹{current_price:,.2f}`\n"
            f"**Position Value:** `₹{position_value:,.2f}`\n"
            f"**Delta Threshold:** `₹{threshold:,.2f}`\n"
            f"**Auto-Hedge:** `OFF` (use `/auto_hedge on` to enable)"
        )
        
        await update.message.reply_text(status_text, parse_mode=ParseMode.MARKDOWN)
        
    except ValueError:
        await update.message.reply_text("❌ Invalid quantity or threshold. Please use numbers.")
    except Exception as e:
        log.error(f"Error in monitor_index command: {e}")
        await update.message.reply_text("❌ Error setting up monitoring. Please try again.")

async def hedge_now_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Manually trigger a hedge."""
    try:
        if len(context.args) < 2:
            await update.message.reply_text(
                "❌ Usage: `/hedge_now <SYMBOL> <QUANTITY>`\n\n"
                "Example: `/hedge_now RELIANCE 100`\n"
                "This will hedge 100 shares of RELIANCE."
            )
            return
        
        symbol = context.args[0].upper()
        quantity = int(context.args[1])
        
        # Get current price
        if symbol in kite_data_fetcher.indices:
            current_price = await kite_data_fetcher.get_index_price(symbol)
        else:
            current_price = await kite_data_fetcher.get_stock_price(symbol)
        
        if not current_price:
            await update.message.reply_text(f"❌ Could not fetch price for {symbol}")
            return
        
        # Calculate hedge value
        hedge_value = quantity * current_price
        
        # Create hedge order
        order_request = KiteOrderRequest(
            symbol=symbol,
            side='SELL',  # Short to hedge long position
            order_type=OrderType.MARKET,
            quantity=quantity,
            product=ProductType.NRML
        )
        
        # Execute the hedge
        result = await kite_execution_engine.execute_order(order_request, update.effective_chat.id)
        
        if result.success:
            success_text = (
                f"✅ **Hedge Executed Successfully**\n\n"
                f"**Symbol:** `{symbol}`\n"
                f"**Quantity:** `{quantity:,}`\n"
                f"**Side:** `SELL` (Short)\n"
                f"**Fill Price:** `₹{result.avg_fill_price:,.2f}`\n"
                f"**Total Value:** `₹{result.total_cost:,.2f}`\n"
                f"**Fees:** `₹{result.fees:,.2f}`\n"
                f"**Order ID:** `{result.order_id}`"
            )
            await update.message.reply_text(success_text, parse_mode=ParseMode.MARKDOWN)
        else:
            error_text = (
                f"❌ **Hedge Failed**\n\n"
                f"**Error:** {result.error_message}\n"
                f"**Symbol:** `{symbol}`\n"
                f"**Quantity:** `{quantity:,}`"
            )
            await update.message.reply_text(error_text, parse_mode=ParseMode.MARKDOWN)
            
    except ValueError:
        await update.message.reply_text("❌ Invalid quantity. Please use a number.")
    except Exception as e:
        log.error(f"Error in hedge_now command: {e}")
        await update.message.reply_text("❌ Error executing hedge. Please try again.")

async def hedge_futures_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Start futures hedging conversation."""
    keyboard = [
        [InlineKeyboardButton("NIFTY 50", callback_data="futures_NIFTY 50")],
        [InlineKeyboardButton("BANK NIFTY", callback_data="futures_BANK NIFTY")],
        [InlineKeyboardButton("NIFTY FIN SERVICE", callback_data="futures_NIFTY FIN SERVICE")],
        [InlineKeyboardButton("Cancel", callback_data="cancel")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    await update.message.reply_text(
        "**📈 Futures Hedging**\n\n"
        "Select the underlying index for futures hedging:",
        reply_markup=reply_markup,
        parse_mode=ParseMode.MARKDOWN
    )
    
    return SELECT_FUTURES_EXPIRY

async def select_futures_expiry(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Handle futures expiry selection."""
    query = update.callback_query
    await query.answer()
    
    if query.data == "cancel":
        await query.edit_message_text("❌ Futures hedging cancelled.")
        return ConversationHandler.END
    
    # Extract underlying from callback data
    underlying = query.data.replace("futures_", "")
    context.user_data['futures_underlying'] = underlying
    
    # Get available expiries (simplified - you'd fetch from Kite)
    keyboard = [
        [InlineKeyboardButton("Current Month", callback_data="expiry_current")],
        [InlineKeyboardButton("Next Month", callback_data="expiry_next")],
        [InlineKeyboardButton("Far Month", callback_data="expiry_far")],
        [InlineKeyboardButton("Cancel", callback_data="cancel")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    
    await query.edit_message_text(
        f"**📅 Select Expiry**\n\n"
        f"**Underlying:** `{underlying}`\n\n"
        f"Select the futures expiry:",
        reply_markup=reply_markup,
        parse_mode=ParseMode.MARKDOWN
    )
    
    return SELECT_QUANTITY

async def select_quantity(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Handle quantity selection."""
    query = update.callback_query
    await query.answer()
    
    if query.data == "cancel":
        await query.edit_message_text("❌ Futures hedging cancelled.")
        return ConversationHandler.END
    
    expiry = query.data.replace("expiry_", "")
    context.user_data['futures_expiry'] = expiry
    
    await query.edit_message_text(
        f"**📊 Enter Quantity**\n\n"
        f"**Underlying:** `{context.user_data['futures_underlying']}`\n"
        f"**Expiry:** `{expiry}`\n\n"
        f"Enter the number of lots to hedge:\n"
        f"(1 lot = 50 units for NIFTY, 25 units for BANK NIFTY)",
        parse_mode=ParseMode.MARKDOWN
    )
    
    return CONFIRM_HEDGE

async def confirm_hedge(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Handle hedge confirmation."""
    try:
        quantity = int(update.message.text)
        underlying = context.user_data['futures_underlying']
        expiry = context.user_data['futures_expiry']
        
        # Get current futures price (simplified)
        current_price = await kite_data_fetcher.get_index_price(underlying)
        if not current_price:
            await update.message.reply_text(f"❌ Could not fetch price for {underlying}")
            return ConversationHandler.END
        
        # Calculate lot size
        lot_size = 25 if "BANK" in underlying else 50
        total_quantity = quantity * lot_size
        total_value = total_quantity * current_price
        
        # Create confirmation keyboard
        keyboard = [
            [InlineKeyboardButton("✅ Confirm Hedge", callback_data="confirm_hedge")],
            [InlineKeyboardButton("❌ Cancel", callback_data="cancel")]
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        
        await update.message.reply_text(
            f"**🔍 Hedge Confirmation**\n\n"
            f"**Underlying:** `{underlying}`\n"
            f"**Expiry:** `{expiry}`\n"
            f"**Lots:** `{quantity}`\n"
            f"**Quantity:** `{total_quantity:,}` units\n"
            f"**Price:** `₹{current_price:,.2f}`\n"
            f"**Total Value:** `₹{total_value:,.2f}`\n\n"
            f"Confirm this futures hedge?",
            reply_markup=reply_markup,
            parse_mode=ParseMode.MARKDOWN
        )
        
        context.user_data['hedge_quantity'] = quantity
        context.user_data['hedge_total_quantity'] = total_quantity
        context.user_data['hedge_price'] = current_price
        
        return ConversationHandler.END
        
    except ValueError:
        await update.message.reply_text("❌ Invalid quantity. Please enter a number.")
        return SELECT_QUANTITY

async def execute_futures_hedge(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Execute the confirmed futures hedge."""
    query = update.callback_query
    await query.answer()
    
    if query.data == "cancel":
        await query.edit_message_text("❌ Futures hedging cancelled.")
        return
    
    try:
        # Get hedge details from context
        underlying = context.user_data['futures_underlying']
        total_quantity = context.user_data['hedge_total_quantity']
        current_price = context.user_data['hedge_price']
        
        # Create futures order
        order_request = KiteOrderRequest(
            symbol=f"{underlying}FUT",  # Simplified symbol
            side='SELL',
            order_type=OrderType.MARKET,
            quantity=total_quantity,
            product=ProductType.NRML
        )
        
        # Execute the order
        result = await kite_execution_engine.execute_order(order_request, update.effective_chat.id)
        
        if result.success:
            success_text = (
                f"✅ **Futures Hedge Executed**\n\n"
                f"**Underlying:** `{underlying}`\n"
                f"**Quantity:** `{total_quantity:,}` units\n"
                f"**Side:** `SELL` (Short)\n"
                f"**Fill Price:** `₹{result.avg_fill_price:,.2f}`\n"
                f"**Total Value:** `₹{result.total_cost:,.2f}`\n"
                f"**Fees:** `₹{result.fees:,.2f}`\n"
                f"**Order ID:** `{result.order_id}`"
            )
            await query.edit_message_text(success_text, parse_mode=ParseMode.MARKDOWN)
        else:
            error_text = (
                f"❌ **Futures Hedge Failed**\n\n"
                f"**Error:** {result.error_message}\n"
                f"**Underlying:** `{underlying}`\n"
                f"**Quantity:** `{total_quantity:,}`"
            )
            await query.edit_message_text(error_text, parse_mode=ParseMode.MARKDOWN)
            
    except Exception as e:
        log.error(f"Error executing futures hedge: {e}")
        await query.edit_message_text("❌ Error executing futures hedge. Please try again.")

async def hedge_status_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Show current hedge status."""
    position = db_manager.get_position(update.effective_chat.id)
    if not position:
        await update.message.reply_text("ℹ️ You are not currently monitoring any position.")
        return
    
    mode = "ON" if position['auto_hedge_enabled'] else "OFF"
    status_text = (
        f"**📋 Hedging Status**\n\n"
        f"**Asset:** `{position['asset']}`\n"
        f"**Size:** `{position['size']:,}`\n"
        f"**Delta Threshold:** `₹{position['delta_threshold']:,.2f}`\n"
        f"**Auto-Hedge Mode:** `{mode}`\n"
        f"**Market Status:** {'🟢 OPEN' if kite_data_fetcher.is_market_open() else '🔴 CLOSED'}"
    )
    await update.message.reply_text(status_text, parse_mode=ParseMode.MARKDOWN)

async def hedge_history_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Show hedge history."""
    history = db_manager.get_hedge_history(update.effective_chat.id)
    if not history:
        await update.message.reply_text("ℹ️ No hedge history found.")
        return
    
    report = "**📜 Recent Hedge History**\n\n"
    for item in history[:5]:  # Show last 5 trades
        details = json.loads(item['details']) if item['details'] else {}
        
        action_emoji = "🟢" if item['action'] in ['buy', 'long'] else "🔴"
        action_text = "BUY" if item['action'] in ['buy', 'long'] else "SELL"
        
        report += (
            f"{action_emoji} **{action_text}** `{item['symbol']}`\n"
            f"   • Quantity: `{item['size']:,}`\n"
            f"   • Price: `₹{item['price']:,.2f}`\n"
            f"   • Value: `₹{item['total_cost_usd']:,.2f}`\n"
            f"   • Time: `{item['timestamp'].strftime('%H:%M:%S')}`\n\n"
        )
    
    await update.message.reply_text(report, parse_mode=ParseMode.MARKDOWN)

async def portfolio_risk_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Show portfolio risk analysis."""
    try:
        # Get current holdings
        holdings = db_manager.get_holdings(update.effective_chat.id)
        if not holdings:
            await update.message.reply_text("ℹ️ No portfolio holdings found.")
            return
        
        # Get current prices
        prices = {}
        for holding in holdings:
            symbol = holding['asset_symbol']
            if symbol in kite_data_fetcher.indices:
                price = await kite_data_fetcher.get_index_price(symbol)
            else:
                price = await kite_data_fetcher.get_stock_price(symbol)
            if price:
                prices[symbol] = price
        
        # Convert holdings to portfolio format
        portfolio = []
        for holding in holdings:
            portfolio.append({
                'type': holding['asset_type'],
                'symbol': holding['asset_symbol'],
                'size': holding['quantity']
            })
        
        # Calculate risk metrics
        risk_data = await indian_risk_engine_instance.calculate_portfolio_risk(portfolio, prices)
        
        if not risk_data:
            await update.message.reply_text("❌ Could not calculate risk metrics.")
            return
        
        # Calculate VaR
        var_95 = await indian_risk_engine_instance.calculate_historical_var(portfolio, prices)
        
        risk_text = (
            f"**📊 Portfolio Risk Analysis**\n\n"
            f"**Total Portfolio Value:** `₹{risk_data['total_portfolio_value']:,.2f}`\n"
            f"**Delta Exposure:** `₹{risk_data['total_delta_inr']:,.2f}`\n"
            f"**Delta % of Portfolio:** `{risk_data['delta_exposure_pct']:.1f}%`\n"
            f"**Gamma Exposure:** `₹{risk_data['total_gamma_inr']:,.2f}`\n"
            f"**Vega Exposure:** `₹{risk_data['total_vega_inr']:,.2f}`\n"
            f"**Theta Exposure:** `₹{risk_data['total_theta_inr']:,.2f}`\n"
            f"**1-Day 95% VaR:** `₹{var_95:,.2f}`\n\n"
            f"**Risk Level:** {'🔴 HIGH' if risk_data['delta_exposure_pct'] > 50 else '🟡 MEDIUM' if risk_data['delta_exposure_pct'] > 20 else '🟢 LOW'}"
        )
        
        await update.message.reply_text(risk_text, parse_mode=ParseMode.MARKDOWN)
        
    except Exception as e:
        log.error(f"Error in portfolio_risk command: {e}")
        await update.message.reply_text("❌ Error calculating portfolio risk. Please try again.")

async def cancel_conversation(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    """Cancel the current conversation."""
    query = update.callback_query
    await query.answer()
    await query.edit_message_text("❌ Operation cancelled.")
    return ConversationHandler.END

# Export conversation states
SELECT_STOCK, SELECT_INDEX, SELECT_QUANTITY, CONFIRM_HEDGE = range(4)
ADJUST_DELTA, ADJUST_VAR = range(10, 12)
SELECT_FUTURES_EXPIRY, SELECT_OPTIONS_STRATEGY = range(20, 22)
