import numpy as np
import pandas as pd
import logging
import time
import asyncio
from datetime import datetime, timezone, timedelta
import io
import matplotlib
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from typing import List, Dict, Optional, Any
import pytz

# Import our Indian market data source
from services.kite_data_fetcher import kite_data_fetcher
from config import settings

log = logging.getLogger(__name__)

class IndianRiskEngine:
    """Indian market risk engine with SEBI compliance and Indian market-specific logic."""
    
    def __init__(self):
        # Cache for storing calculated values to avoid excessive API calls
        self.cache = {}
        self.cache_duration_seconds = 4 * 60 * 60  # Cache for 4 hours
        
        # Indian market timezone
        self.ist_tz = pytz.timezone('Asia/Kolkata')
        
        # Common Indian indices
        self.indices = {
            'NIFTY 50': 'NIFTY 50',
            'BANK NIFTY': 'NIFTY BANK',
            'NIFTY FIN SERVICE': 'NIFTY FIN SERVICE',
            'NIFTY IT': 'NIFTY IT',
            'NIFTY PHARMA': 'NIFTY PHARMA',
            'NIFTY AUTO': 'NIFTY AUTO',
            'NIFTY FMCG': 'NIFTY FMCG',
            'NIFTY METAL': 'NIFTY METAL',
            'NIFTY REALTY': 'NIFTY REALTY',
            'NIFTY PSU BANK': 'NIFTY PSU BANK'
        }
        
        log.info("Indian Risk Engine initialized with caching enabled.")

    async def calculate_beta(self, stock_symbol: str, index_symbol: str = "NIFTY 50") -> float | None:
        """
        Calculates the beta of a stock relative to an index using historical data.
        Uses a cache to avoid re-calculating on every run.
        """
        cache_key = f"beta:{stock_symbol}:{index_symbol}"
        
        # 1. Check cache first
        if cache_key in self.cache:
            cached_data = self.cache[cache_key]
            if time.time() - cached_data['timestamp'] < self.cache_duration_seconds:
                log.info(f"Using cached beta for {cache_key}: {cached_data['beta']:.4f}")
                return cached_data['beta']

        log.info(f"Cache miss or expired for {cache_key}. Fetching fresh historical data...")

        # 2. Fetch historical data for both stock and index
        try:
            end_date = datetime.now(self.ist_tz)
            start_date = end_date - timedelta(days=90)
            
            stock_task = kite_data_fetcher.fetch_historical_data(stock_symbol, start_date, end_date)
            index_task = kite_data_fetcher.fetch_historical_data(index_symbol, start_date, end_date)
            
            stock_df, index_df = await asyncio.gather(stock_task, index_task)

            if stock_df is None or index_df is None:
                log.error("Failed to fetch historical data for one or both symbols.")
                return None
        except Exception as e:
            log.error(f"Error during concurrent fetch for beta calculation: {e}")
            return None

        # 3. Align data and calculate beta
        merged_df = pd.merge(stock_df[['timestamp', 'close']], index_df[['timestamp', 'close']], 
                           on='timestamp', suffixes=('_stock', '_index'))
        
        if len(merged_df) < 30:
            log.warning("Not enough overlapping historical data to calculate beta accurately.")
            return 1.0

        # Calculate daily returns
        returns = merged_df[['close_stock', 'close_index']].pct_change().dropna()
        
        # Calculate covariance matrix
        covariance_matrix = returns.cov()
        
        # Beta = Cov(Stock, Index) / Var(Index)
        beta = covariance_matrix.loc['close_stock', 'close_index'] / returns['close_index'].var()
        
        log.info(f"Calculated new beta for {cache_key}: {beta:.4f}")

        # 4. Update cache
        self.cache[cache_key] = {'beta': beta, 'timestamp': time.time()}

        return beta

    def calculate_futures_hedge(self, spot_position_value: float, futures_price: float, 
                               lot_size: int = 50) -> dict:
        """
        Calculates the required futures hedge for a spot position to become delta-neutral.
        """
        # For Nifty futures, lot size is typically 50
        required_hedge_value = -spot_position_value  # Short futures to hedge long spot
        required_lots = required_hedge_value / (futures_price * lot_size)
        
        # Round to nearest lot
        required_lots = round(required_lots)
        actual_hedge_value = required_lots * futures_price * lot_size
        
        log.info(f"Futures hedge calculation: spot_value=₹{spot_position_value:,.2f}, "
                f"futures_price=₹{futures_price:,.2f}, required_lots={required_lots}, "
                f"hedge_value=₹{actual_hedge_value:,.2f}")

        return {
            "spot_position_value": spot_position_value,
            "required_hedge_value": actual_hedge_value,
            "required_lots": required_lots,
            "futures_price": futures_price,
            "lot_size": lot_size
        }
    
    async def calculate_options_greeks(self, underlying_price: float, option_data: dict, 
                                     risk_free_rate: float = 0.06) -> dict | None:
        """
        Calculates options Greeks using Black-Scholes model for Indian options.
        """
        try:
            # Extract option parameters
            strike_price = option_data.get('strike_price')
            expiry_date = option_data.get('expiry_date')
            option_type = option_data.get('option_type')  # 'CE' or 'PE'
            current_price = option_data.get('last_price', 0)
            
            if not all([strike_price, expiry_date, option_type]):
                log.error("Missing required option parameters")
                return None
            
            # Calculate time to expiry
            expiry_datetime = datetime.strptime(expiry_date, '%Y-%m-%d').replace(tzinfo=self.ist_tz)
            time_to_expiry = (expiry_datetime - datetime.now(self.ist_tz)).total_seconds() / (365.25 * 24 * 60 * 60)
            
            if time_to_expiry <= 0:
                log.warning(f"Option has already expired: {expiry_date}")
                return None
            
            # Estimate volatility from option price (simplified)
            # In production, you'd use implied volatility from the market
            volatility = 0.25  # 25% annualized volatility (placeholder)
            
            # Convert option type for Black-Scholes
            option_flag = 'c' if option_type == 'CE' else 'p'
            
            # Calculate Greeks using Black-Scholes
            from py_vollib.black_scholes.greeks.analytical import delta, gamma, vega, theta
            from py_vollib.black_scholes import black_scholes
            
            S = float(underlying_price)
            K = float(strike_price)
            T = time_to_expiry
            r = risk_free_rate
            sigma = volatility
            
            # Calculate option price and Greeks
            option_price = black_scholes(option_flag, S, K, T, r, sigma)
            option_delta = delta(option_flag, S, K, T, r, sigma)
            option_gamma = gamma(option_flag, S, K, T, r, sigma)
            option_vega = vega(option_flag, S, K, T, r, sigma) / 100  # Per 1% change in volatility
            option_theta = theta(option_flag, S, K, T, r, sigma) / 365  # Per day
            
            return {
                "delta": option_delta,
                "gamma": option_gamma,
                "vega": option_vega,
                "theta": option_theta,
                "price": option_price,
                "implied_volatility": volatility,
                "time_to_expiry": T
            }
            
        except Exception as e:
            log.error(f"Error calculating options Greeks: {e}")
            return None
    
    async def calculate_portfolio_risk(self, portfolio: list, prices: dict) -> dict:
        """
        Calculates comprehensive risk metrics for an Indian market portfolio.
        """
        # Initialize aggregators
        total_delta_inr = 0.0
        total_gamma_inr = 0.0
        total_vega_inr = 0.0
        total_theta_inr = 0.0
        total_portfolio_value = 0.0
        
        # Get Nifty price as reference
        nifty_price = prices.get('NIFTY 50', 0)
        if nifty_price == 0:
            return {}

        for position in portfolio:
            pos_type = position['type']
            size = position.get('size', 0)
            symbol = position.get('symbol', '')
            current_price = prices.get(symbol, 0)

            if pos_type == 'equity':
                # Equity positions have 1:1 delta
                position_value = size * current_price
                total_delta_inr += position_value
                total_portfolio_value += position_value
            
            elif pos_type == 'futures':
                # Futures positions (assuming Nifty futures)
                position_value = size * current_price * 50  # 50 is lot size
                total_delta_inr += position_value
                total_portfolio_value += abs(position_value)

            elif pos_type == 'options':
                # Options positions
                option_data = await self._get_option_data(symbol)
                if option_data:
                    greeks = await self.calculate_options_greeks(current_price, option_data)
                    if greeks:
                        # Convert Greek units to portfolio-level INR values
                        total_delta_inr += size * greeks['delta'] * current_price
                        total_gamma_inr += size * greeks['gamma'] * current_price
                        total_vega_inr += size * greeks['vega']
                        total_theta_inr += size * greeks['theta']
                        
                        # Add option premium to portfolio value
                        total_portfolio_value += size * greeks['price']
        
        # Calculate risk metrics
        delta_exposure_pct = (abs(total_delta_inr) / total_portfolio_value * 100) if total_portfolio_value > 0 else 0
        
        return {
            "total_delta_inr": total_delta_inr,
            "total_gamma_inr": total_gamma_inr,
            "total_vega_inr": total_vega_inr,
            "total_theta_inr": total_theta_inr,
            "total_portfolio_value": total_portfolio_value,
            "delta_exposure_pct": delta_exposure_pct,
            "nifty_price": nifty_price
        }
    
    async def _get_option_data(self, symbol: str) -> Optional[dict]:
        """Get option data for a symbol."""
        # This is a placeholder - you'd need to parse the option symbol
        # and fetch actual option data from Kite
        try:
            # Parse option symbol (e.g., "NIFTY23DEC15000CE")
            # This is a simplified parser
            if len(symbol) >= 15:
                underlying = symbol[:5]  # NIFTY
                expiry = symbol[5:12]   # 23DEC
                strike = symbol[12:17]  # 15000
                option_type = symbol[17:]  # CE or PE
                
                return {
                    'underlying': underlying,
                    'expiry_date': self._parse_expiry(expiry),
                    'strike_price': float(strike),
                    'option_type': option_type
                }
        except Exception as e:
            log.error(f"Error parsing option symbol {symbol}: {e}")
        
        return None
    
    def _parse_expiry(self, expiry_str: str) -> str:
        """Parse expiry string to date format."""
        try:
            # Convert "23DEC" to "2023-12-29" (last Thursday of December)
            year = "20" + expiry_str[:2]
            month = expiry_str[2:5]
            
            # Map month abbreviations to numbers
            month_map = {
                'JAN': '01', 'FEB': '02', 'MAR': '03', 'APR': '04',
                'MAY': '05', 'JUN': '06', 'JUL': '07', 'AUG': '08',
                'SEP': '09', 'OCT': '10', 'NOV': '11', 'DEC': '12'
            }
            
            month_num = month_map.get(month, '01')
            return f"{year}-{month_num}-29"  # Simplified - should be last Thursday
        except Exception as e:
            log.error(f"Error parsing expiry {expiry_str}: {e}")
            return "2023-12-29"  # Default fallback
    
    async def calculate_historical_var(self, portfolio: list, prices: dict, 
                                     days: int = 90, confidence_level: float = 0.95) -> float | None:
        """
        Calculates 1-day Value at Risk (VaR) using Historical Simulation for Indian markets.
        """
        log.info(f"Calculating {confidence_level:.0%} VaR over {days} days...")
        
        # 1. Get total portfolio value
        risk_data = await self.calculate_portfolio_risk(portfolio, prices)
        total_value = risk_data.get('total_portfolio_value', 0)

        if total_value == 0:
            return 0.0

        # 2. Fetch historical data for Nifty (as proxy for market)
        try:
            end_date = datetime.now(self.ist_tz)
            start_date = end_date - timedelta(days=days)
            
            hist_df = await kite_data_fetcher.fetch_historical_data('NIFTY 50', start_date, end_date)
            
            if hist_df is None or hist_df.empty:
                log.error("Could not fetch historical data for VaR calculation.")
                return None
        except Exception as e:
            log.error(f"Error fetching historical data for VaR: {e}")
            return None
        
        # 3. Calculate historical daily returns
        hist_df['returns'] = hist_df['close'].pct_change().dropna()
        
        # 4. Simulate portfolio P&L
        simulated_pnl = hist_df['returns'] * total_value
        
        # 5. Find the VaR at the specified confidence level
        var_value = simulated_pnl.quantile(1 - confidence_level)
        log.info(f"Calculated 1-Day 95% VaR: ₹{var_value:,.2f}")
        return var_value
    
    def estimate_slippage_and_cost(self, order_book: dict, size: int, side: str) -> dict:
        """
        Estimates the average fill price and slippage for a given order size.
        """
        # This is a placeholder - you'd need actual order book data from Kite
        # For now, we'll use simplified estimates
        
        mid_price = 1000  # Placeholder
        slippage_pct = 0.1  # 0.1% slippage estimate
        
        if side == 'BUY':
            avg_fill_price = mid_price * (1 + slippage_pct / 100)
        else:
            avg_fill_price = mid_price * (1 - slippage_pct / 100)
        
        total_cost = avg_fill_price * size
        slippage_amount = abs(avg_fill_price - mid_price) * size
        
        return {
            "avg_fill_price": avg_fill_price,
            "total_cost_inr": total_cost,
            "slippage_inr": slippage_amount,
            "slippage_pct": slippage_pct
        }
    
    async def run_stress_test(self, portfolio: list, prices: dict, scenario: dict) -> dict:
        """Calculates the P&L of a portfolio under given market shock scenarios."""
        
        # 1. Calculate the portfolio's current value
        risk_data = await self.calculate_portfolio_risk(portfolio, prices)
        initial_value = risk_data.get('total_portfolio_value', 0)

        # 2. Define the stressed market conditions
        stressed_prices = prices.copy()
        price_change_pct = scenario.get('price_change_pct', 0)
        
        # Apply stress to all prices
        for symbol in stressed_prices:
            stressed_prices[symbol] *= (1 + price_change_pct)
        
        # 3. Calculate the portfolio's value under stress
        stressed_risk_data = await self.calculate_portfolio_risk(portfolio, stressed_prices)
        stressed_value = stressed_risk_data.get('total_portfolio_value', 0)
        
        # 4. Calculate P&L
        stressed_pnl = stressed_value - initial_value

        return {
            "initial_value": initial_value,
            "stressed_value": stressed_value,
            "stressed_pnl": stressed_pnl,
            "scenario_name": scenario.get('name', 'Unknown'),
            "price_change_pct": price_change_pct
        }
    
    def generate_hedge_history_chart(self, history_data: List[Dict]) -> io.BytesIO | None:
        """
        Generates a professional chart of hedge history for Indian markets.
        """
        if not history_data:
            return None

        # 1. Data Preparation
        df = pd.DataFrame(history_data)
        df['timestamp'] = pd.to_datetime(df['timestamp'])
        df = df.sort_values('timestamp')
        
        # Calculate cumulative position and additional metrics
        df['net_hedge_position'] = df['size'].cumsum()
        df['position_change'] = df['size']
        
        # Calculate summary statistics
        max_position = df['net_hedge_position'].max()
        min_position = df['net_hedge_position'].min()
        current_position = df['net_hedge_position'].iloc[-1]
        total_volume = df['size'].abs().sum()

        # 2. Enhanced Theming and Styling
        plt.style.use('dark_background')
        
        # Create figure with custom styling
        fig, ax = plt.subplots(figsize=(12, 8), facecolor='#0f1419')
        ax.set_facecolor('#0f1419')

        # 3. Enhanced Plotting
        # Main line with gradient-like effect
        line = ax.plot(
            df['timestamp'], df['net_hedge_position'], 
            linewidth=3, color='#00d4ff', alpha=0.9,
            label='Net Hedge Position'
        )[0]
        
        # Add markers for individual hedge actions
        for i, row in df.iterrows():
            if row['position_change'] > 0:
                color = '#00ff88'
                marker = '^'  # Up arrow for long positions
            else:
                color = '#ff4444'
                marker = 'v'  # Down arrow for short positions
            
            size = min(abs(row['position_change']) * 30 + 80, 200)
            ax.scatter(row['timestamp'], row['net_hedge_position'], 
                    c=color, s=size, alpha=0.8, marker=marker,
                    edgecolors='white', linewidth=2, zorder=5)

        # Add area fill under the line
        ax.fill_between(df['timestamp'], df['net_hedge_position'], 
                    alpha=0.2, color='#00d4ff')

        # Add zero line for reference
        ax.axhline(y=0, color='#666666', linestyle='--', alpha=0.5, linewidth=1)

        # 4. Enhanced Labels and Title
        title_text = f'Indian Market Hedge Position Over Time\nCurrent: {current_position:,.0f} units'
        ax.set_title(title_text, color='white', fontsize=16, pad=25, 
                    fontweight='bold', linespacing=1.2)
        
        ax.set_xlabel('Date & Time (IST)', color='#cccccc', fontsize=12, fontweight='bold')
        ax.set_ylabel('Net Position (Units)', color='#cccccc', fontsize=12, fontweight='bold')

        # 5. Grid and Styling
        ax.grid(True, linestyle='-', alpha=0.1, color='white')
        ax.grid(True, linestyle='--', alpha=0.05, color='white', which='minor')
        
        # Customize spines
        for spine in ax.spines.values():
            spine.set_edgecolor('#333333')
            spine.set_linewidth(1.5)

        # 6. Date formatting
        time_range = df['timestamp'].max() - df['timestamp'].min()
        if time_range.days > 7:
            date_format = mdates.DateFormatter('%m-%d')
            ax.xaxis.set_major_locator(mdates.DayLocator(interval=max(1, time_range.days // 10)))
        elif time_range.days > 1:
            date_format = mdates.DateFormatter('%m-%d\n%H:%M')
            ax.xaxis.set_major_locator(mdates.HourLocator(interval=max(1, int(time_range.total_seconds() // 3600 // 10))))
        else:
            date_format = mdates.DateFormatter('%H:%M')
            ax.xaxis.set_major_locator(mdates.HourLocator(interval=max(1, int(time_range.total_seconds() // 3600 // 8))))
        
        ax.xaxis.set_major_formatter(date_format)
        
        # 7. Add Summary Statistics Box
        stats_text = f"""Position Summary:
            Current: {current_position:,.0f}
            Max: {max_position:,.0f}
            Min: {min_position:,.0f}
            Total Volume: {total_volume:,.0f}
            Total Trades: {len(df):,}"""
        
        ax.text(0.98, 0.98, stats_text, transform=ax.transAxes, 
                verticalalignment='top', horizontalalignment='right',
                bbox=dict(boxstyle='round,pad=0.8', facecolor='#1a1a1a', 
                        edgecolor='#00d4ff', alpha=0.9, linewidth=1.5),
                fontsize=10, color='#ffffff', fontfamily='monospace')

        # 8. Add Legend
        from matplotlib.lines import Line2D
        legend_elements = [
            Line2D([0], [0], color='#00d4ff', linewidth=3, label='Net Position'),
            Line2D([0], [0], marker='o', color='w', markerfacecolor='#00ff88', 
                markersize=8, label='Long Hedge', linestyle='None'),
            Line2D([0], [0], marker='o', color='w', markerfacecolor='#ff4444', 
                markersize=8, label='Short Hedge', linestyle='None')
        ]
        
        ax.legend(handles=legend_elements, loc='upper left', 
                facecolor='#1a1a1a', edgecolor='#00d4ff', 
                labelcolor='#ffffff', fontsize=10, framealpha=0.9)

        # 9. Final touches
        plt.tight_layout()
        fig.patch.set_edgecolor('#333333')
        fig.patch.set_linewidth(2)

        # 10. Save with high quality
        buf = io.BytesIO()
        fig.savefig(buf, format='png', transparent=False, dpi=150, 
                    bbox_inches='tight', facecolor='#0f1419', 
                    edgecolor='#333333', pad_inches=0.2)
        buf.seek(0)
        
        plt.close(fig)
        return buf

# Create a single instance
indian_risk_engine_instance = IndianRiskEngine()
