import os
from google.oauth2 import service_account
from googleapiclient.discovery import build
import pandas as pd

SCOPES = ["https://www.googleapis.com/auth/spreadsheets.readonly"]

def get_gsheet_data(spreadsheet_id: str, range_name: str) -> pd.DataFrame:
    """ 
    Mengambil data dari Google Sheets dan return sebagai DataFrame.
    Membutuhkan file credentials.json dari Google Cloud Console.
    """
    creds = service_account.Credentials.from_service_account_file(
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"],
        scopes=SCOPES
    )
    service = build("sheets", "v4", credentials=creds)
    sheet = service.spreadsheets()
    
    result = (
        sheet.values()
        .get(spreadsheetId=spreadsheet_id, range=range_name)
        .execute()
    )
    values = result.get("values", [])
    
    if not values:
        raise ValueError("Tidak ada data di Google Sheets")
    
    # Baris pertama sebagai header
    headers = values[0]
    rows = values[1:]
    return pd.DataFrame(rows, columns=headers)