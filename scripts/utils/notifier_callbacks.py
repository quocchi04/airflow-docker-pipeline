import json
from multiprocessing import context

from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
import requests
import logging
import os
import pymsteams

BASE_API = os.environ.get("API_BASE_URL")
API_USER = os.environ.get("API_USER")
API_PASSWORD = os.environ.get("API_PASSWORD")

def send_google_chat_notification(space_name: str, call_type: str, json_payload: dict=None, message: str=None):
    from aiflow.hooks import BaseHook
    
    if call_type == "webhook":
        conn = BaseHook.get_connection(f"{space_name.lower()}_webhook")
        webhook_url = conn.host
        if not webhook_url:
            raise ValueError(f"No google chat wenbhook URL in aiflow variables: {space_name}")
        requests.post(webhook_url, json=json_payload)
        return