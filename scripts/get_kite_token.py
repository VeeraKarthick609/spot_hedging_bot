#!/usr/bin/env python3
"""
Kite Connect Access Token Generator

This script helps you obtain an access token for Kite Connect API.
Run this script and follow the instructions to get your access token.
"""

import os
import sys
from kiteconnect import KiteConnect
from urllib.parse import urlparse, parse_qs
import webbrowser
import time

def get_access_token():
    """Interactive script to get Kite Connect access token."""
    
    print("=== Kite Connect Access Token Generator ===\n")
    
    # Get API credentials
    api_key = input("Enter your Kite API Key: ").strip()
    api_secret = input("Enter your Kite API Secret: ").strip()
    
    if not api_key or not api_secret:
        print("❌ API Key and Secret are required!")
        return None
    
    # Initialize Kite Connect
    kite = KiteConnect(api_key=api_key)
    
    # Generate login URL
    login_url = kite.login_url()
    print(f"\n🔗 Login URL: {login_url}")
    
    # Open browser
    print("\n🌐 Opening browser for Kite login...")
    webbrowser.open(login_url)
    
    print("\n📋 Instructions:")
    print("1. Log in to your Kite account in the browser")
    print("2. After successful login, you'll be redirected")
    print("3. Copy the 'request_token' from the URL")
    print("4. Paste it below")
    
    # Get request token
    request_token = input("\nEnter the request_token from the URL: ").strip()
    
    if not request_token:
        print("❌ Request token is required!")
        return None
    
    try:
        # Generate session
        data = kite.generate_session(request_token, api_secret=api_secret)
        access_token = data["access_token"]
        
        print(f"\n✅ Success! Your access token: {access_token}")
        print(f"📅 Token expires at: {data.get('login_time', 'Unknown')}")
        
        # Save to .env file
        save_to_env(api_key, api_secret, access_token)
        
        return access_token
        
    except Exception as e:
        print(f"❌ Error generating access token: {e}")
        return None

def save_to_env(api_key, api_secret, access_token):
    """Save credentials to .env file."""
    
    env_content = f"""# Kite Connect API Credentials
KITE_API_KEY={api_key}
KITE_API_SECRET={api_secret}
KITE_ACCESS_TOKEN={access_token}

# Other settings (modify as needed)
KITE_PAPER_TRADING=true
ENABLE_INDIAN_MARKETS=true
ENABLE_ML_PREDICTIONS=false
"""
    
    try:
        with open('.env', 'w') as f:
            f.write(env_content)
        print("\n💾 Credentials saved to .env file")
        print("⚠️  Remember to keep your .env file secure and never commit it to version control!")
        
    except Exception as e:
        print(f"❌ Error saving to .env file: {e}")
        print("Please manually create a .env file with the following content:")
        print(env_content)

def main():
    """Main function."""
    try:
        access_token = get_access_token()
        if access_token:
            print("\n🎉 Setup complete! You can now run your hedging bot.")
            print("Run: python main.py")
        else:
            print("\n❌ Failed to get access token. Please try again.")
            sys.exit(1)
            
    except KeyboardInterrupt:
        print("\n\n⏹️  Setup cancelled by user.")
        sys.exit(0)
    except Exception as e:
        print(f"\n❌ Unexpected error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
