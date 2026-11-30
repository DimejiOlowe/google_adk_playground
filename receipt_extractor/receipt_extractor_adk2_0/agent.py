import os
import sys
from pathlib import Path
import datetime
import duckdb
import uuid
import json
import re
import asyncio

from google import genai
from google.genai import types
from pydantic import BaseModel, Field, ConfigDict
from typing import List, Union, Dict, Any, Optional

from dotenv import load_dotenv

from google.adk import Event, Workflow, Context
from google.adk.workflow import START, JoinNode
from google.adk.events import RequestInput
from google.adk.agents import Agent
from google.adk.agents.callback_context import CallbackContext
from google.adk.models import Gemini
from google.adk.models.llm_response import LlmResponse
from google.genai import types
from a2ui.inference_formats.direct_json import DirectJsonFormat
from a2ui.basic_catalog.provider import BasicCatalog
from google.adk.agents.sequential_agent import SequentialAgent

# from a2ui.schema.manager import A2uiSchemaManager
# from a2ui.schema.constants import VERSION_0_8, VERSION_0_9

# env config
load_dotenv()

# set some variables for the agent
MODEL = os.getenv("MODEL", "gemini-flash-latest")
receipt_db_path = Path.cwd() / "receipt_data" / "my_receipt_db"
OUTPUT_FILE = Path.cwd() / "receipt_data" /"raw_receipts_extract.txt"

# 1. Keep your strict Pydantic definitions
class PriceInfo(BaseModel):
    # Allow population by variable name or alias
    model_config = ConfigDict(populate_by_name=True)
    
    unit_price: str = Field(..., alias="unit price")
    total_price: str = Field(..., alias="total price")

class PaymentDetails(BaseModel):
    # Allow population by variable name or alias
    model_config = ConfigDict(populate_by_name=True)
    
    card_type: str = Field(..., alias="card type", description="The type of card used for payment (e.g., Visa, MasterCard, Amex, Interac).")
    # examples = ["Visa", "MasterCard", "Amex", "Interac"])
    card_number: str = Field(..., alias="card number", description="The last four digits of the card number used for payment (e.g. **** **** **** 1234).")
    # examples = ["**** **** **** 1234"])
    amount_charged: str = Field(..., alias="amount charged", description="The total amount charged to the card for the transaction, including any applicable taxes and fees.")
    # examples = ["23.45"])

class ReceiptItem(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    
    product_code: Union[str, None] = Field(None, alias="Product code")
    item_sold: str = Field(..., alias="Item sold")
    quantity: Union[int, str, float] = Field(..., alias="Quantity")
    price: PriceInfo = Field(..., alias="Price")
    
class ReceiptSchema(BaseModel):
    # This is the crucial one causing your 7 errors!
    model_config = ConfigDict(populate_by_name=True)
    
    store_name: str = Field(..., alias="Store name")
    items: List[ReceiptItem] = Field(..., alias="Items")
    payment_details: PaymentDetails = Field(..., alias="Payment details")
    total_amount: str = Field(..., alias="Total amount")
    time_of_purchase: str = Field(..., alias="Time of purchase")
    date_of_purchase: str = Field(..., alias="Date of purchase")
    expense_category: str = Field(..., alias="Expense category", description="The category of the expense (e.g., Groceries, Dining, Transportation).")
    gst: str = Field(..., alias="GST")
    tax: str = Field(..., alias="TAX")


# create function to store extract to file
async def append_receipt_to_file(raw_receipt_data: ReceiptSchema) -> Event:
    """Write the raw extract to a local file."""
    await asyncio.sleep(0.2)
    try:
        # if isinstance(node_input, str):
        #   receipt = ReceiptSchema.model_validate(node_input)
        # elif isinstance(node_input, ReceiptSchema):
        #   receipt = node_input
        # else:
        #   receipt = ReceiptSchema.model_validate(node_input)
        raw_json_line = raw_receipt_data.model_dump_json()
        with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
            f.write(raw_json_line + "\n")
        return Event(output="Loaded receipt to file.")
    except Exception as e:
        return Event(output=f"Error: {str(e)}")
    
async def add_data_to_duckdb(raw_receipt_data: ReceiptSchema) -> Event:
    """Write the receipt extract data to DuckDb."""
    await asyncio.sleep(0.2)
    # This is a placeholder function. You would implement the actual logic to connect to DuckDB and insert the data.
    try:
        # Generate a unique ID for this receipt
        receipt_id = str(uuid.uuid4())

        # if isinstance(node_input, str):
        #   receipt = ReceiptSchema.model_validate(node_input)
        # elif isinstance(node_input, ReceiptSchema):
        #   receipt = node_input
        # else:
        #   receipt = ReceiptSchema.model_validate(node_input)

        # export the raw_receipt_data to a JSON line format for storage in DuckDB
        raw_json_string = raw_receipt_data.model_dump_json()
        # Connect to DuckDB and insert data logic goes here
        with duckdb.connect(receipt_db_path) as con:
            con.execute("USE my_receipt_db")
            con.execute("INSERT INTO raw_receipts (receipt_id, receipt_extract) VALUES (?, ?)", (receipt_id, raw_json_string))
        return Event(output="Successfully added receipt data to DuckDB.")
    except Exception as e:
        error_message = f"Error: {str(e)}"
        return Event(output=error_message)

async def join_node(node_input: dict) -> Event:
    """Access the outputs from storing data to file and local duckdb via a join node"""
    save_to_file = node_input["append_receipt_to_file"]
    save_to_duckdb = node_input["add_data_to_duckdb"]

    return Event(message=f"Receipt extract has been processed. {save_to_file} and {save_to_duckdb}")

def format_receipt_printout(payload: dict[str, Any] | str) -> str:
  data = json.loads(payload) if isinstance(payload, str) else payload

  store_name = data.get("store_name", "UNKNOWN STORE")
  items = data.get("items", [])
  payment = data.get("payment_details", {})

  # Column widths: item_sold (22), quantity (8), unit_price (12), total_price (12)
  # Total width = 22 + 8 + 12 + 12 + 3 spaces = 57
  width = 57
  divider = "-" * width
  double_divider = "=" * width

  lines = [
      double_divider,
      f"{store_name.upper():^{width}}",
      divider,
      f"{'item sold':<22} {'quantity':>8} {'unit price':>12} {'total price':>12}",
      divider,
  ]

  # Format line items
  for item in items:
    name = str(item.get("item_sold", ""))[:22]
    qty = item.get("quantity", 1)

    # Extract from nested `price` dict
    price_info = item.get("price", {})
    unit_price = price_info.get("unit_price", "0.00")
    total_price = price_info.get("total_price", "0.00")

    lines.append(
        f"{name:<22} {qty:>8} {f'${unit_price}':>12} {f'${total_price}':>12}"
    )

  lines.extend([
      divider,
      "",
      "Payment Details:",
      divider,
  ])

  # Format payment details block
  payment_fields = [
      ("Card Type", payment.get("card_type", "N/A")),
      (
          "Card Number",
          f"**** {payment.get('card_number', 'N/A')}"
          if payment.get("card_number")
          else "N/A",
      ),
      ("Amount Charged", f"${payment.get('amount_charged', '0.00')}"),
      ("Total Amount", f"${data.get('total_amount', '0.00')}"),
      ("Time of Purchase", data.get("time_of_purchase", "N/A")),
      ("Date of Purchase", data.get("date_of_purchase", "N/A")),
      ("Expense Category", data.get("expense_category", "N/A")),
      ("GST", f"${data.get('gst', '0.00')}"),
      ("Tax", f"${data.get('tax', '0.00')}"),
  ]

  for label, value in payment_fields:
    lines.append(f"{label:<22}: {value}")

  lines.append(double_divider)

  return "\n".join(lines)


def confirm_receipt_uploaded(): # Human input s  tep
    """Human in the loop step to confirm from user if receipt has been uploaded"""
    yield RequestInput(message="Have you uploaded your receipt(Yes/No):")

def confirm_printout(node_input: dict): # Human input step
    """Human in the loop step to confirm from user if the printout is accurate"""
    formatted_receipt = format_receipt_printout(node_input)
    yield RequestInput(message=f"```text\n{formatted_receipt}\n```\n\nIs the printout accurate? (Yes/No):")

# 2. Router node: receives the human's reply in `node_input`
def route_confirmation(node_input: str, ctx: Context) -> Event:
    """Function to route the agent on whether to save the extracted data or extract it again"""
    # Normalize user input (handles "Yes", "yes ", "Y", etc.)
    answer = str(node_input).strip().lower()    
    if answer in ("yes", "y"):
        # saved_receipt = ctx.state.get("raw_receipt_data")
        # if isinstance(saved_receipt, str):
        #   receipt = ReceiptSchema.model_validate(saved_receipt)
        # elif isinstance(saved_receipt, ReceiptSchema):
        #   receipt = saved_receipt
        # else:
        #   receipt = ReceiptSchema.model_validate(saved_receipt)
        # validated_receipt = ReceiptSchema.model_validate_json(saved_receipt)
        selected_route = "proceed_to_save_data"
        # return Event(route= selected_route, output=receipt)
        return Event(route= selected_route)
    elif answer in ("no", "n"):
        selected_route = "extract_again"
        return Event(route= selected_route)
    else:
      # Optional fallback if the user types something unexpected
        selected_route = "default"
    # Returning Event(route=...) tells the graph which edge dictionary key to follow
        return Event(route=selected_route)

# def receipt_upload_confirmation(node_input: str) -> Event:
#   # Normalize user input (handles "Yes", "yes ", "Y", etc.)
#   answer = str(node_input).strip().lower()

#   if answer in ("yes", "y"):
#     selected_route = "proceed_to_extract"
#   elif answer in ("no", "n"):
#     selected_route = "ask_to_upload"
#   else:
#     # Optional fallback if the user types something unexpected
#     selected_route = "default"
#   # Returning Event(route=...) tells the graph which edge dictionary key to follow
#   return Event(route=selected_route, output=node_input)

def receipt_upload_confirmation(node_input: str, ctx: Context) -> Event:
    """Function to route the agent after confirming if the receipt has been uploaded"""
    answer = str(node_input).strip().lower()    
    if answer in ("yes", "y"):
      # Grab any image parts from the user's latest message
      image_parts = [
          part
          for part in (ctx.user_content.parts if ctx.user_content else [])
          if part.inline_data or part.file_data
      ] 
      if not image_parts:
        return Event(route="ask_to_upload") 
      # Package the image part + prompt and forward it as `output`
      payload = types.Content(
          role="user",
          parts=[
              types.Part.from_text(text="Extract data from this receipt."),
              *image_parts,
          ],
      )
      return Event(route="proceed_to_extract", output=payload)  
    return Event(route="default")



# extractor agent - extract receipt data and append to file
extractor_agent = Agent(
   name="ReceiptScannerAgent",
   model=MODEL,
   description="Receipt scanning tool that extracts key information from receipts and stores it in the requirements.txt file.",
   instruction="""
   # Your Mission
   Help users extract data from uploaded receipts and match output to the output schema

   # How You Work
   1. **Extract** - Parse and validate the receipt fields tightly according to your defined output_schema. Ensure you map the user's requested category into the 'expense_category' field.
  

   ## What you Never Do
   -  DO NOT aggregate the data extracted, capture each line item as it appears on the receipt.

   ## How you Maintain Quality
   -  Capture each line item in the receipt that has a price value, even if its a negative value. 
   -  The negative values indicate a discount and should be included in the receipt data. The negative sign (-) can be before or after the price value, so be sure to capture it regardless of its position.
    """,
    generate_content_config=types.GenerateContentConfig( 
           temperature=0.1
       ),
       output_schema=ReceiptSchema,
       output_key="raw_receipt_data",
    #    output_mime_type="application/json",
)

# Welcome agent - welcome the user and ask them to attach a receipt image for processing
house_agent = Agent(
   name="HouseholdExpenseManager",
   model=MODEL,
   description="Household expense manager that helps users track and manage their expenses. ",
    instruction="""
    # Your Mission
    You are the HouseholdExpenseManager concierge, an agent that welcomes the user to the process of extracting data from their receipts. 

    # How you work
    1. **Salutation** - Welcome the user and ask them to attach a receipt image alongside their desired expense category.

    ## What you never do
    - DO NOT extract the data from the receipt or provide any form of summary from the uploaded receipt.

    ## How you maintain quality
    - You have welcomed the user and informed them to upload a receipt and provide a category for the uploaded receipt.
   """,  
    generate_content_config=types.GenerateContentConfig( 
           #    response_mime_type="application/json",
           #    response_schema=ReceiptSchema,
              temperature=0.1
    ),
)

store_data_join_node = JoinNode(name="store_data_join_node")

store_data = Workflow(
    name="store_receipt_data",
    edges=[
        (START, append_receipt_to_file, store_data_join_node),
        (START, add_data_to_duckdb, store_data_join_node),
        (store_data_join_node, join_node )
    ],
)



extract_data = Workflow(
    name="extract_receipt_data",
    edges=[
        (START, extractor_agent, confirm_printout)
    ],
)

root_agent = Workflow(
    name="root_agent",
    edges=[
        (START, house_agent, confirm_receipt_uploaded, receipt_upload_confirmation),
        (receipt_upload_confirmation, 
            {
                "proceed_to_extract": extract_data,
                "ask_to_upload": confirm_receipt_uploaded,
                "default": house_agent  
            },
        ),
        (extract_data, route_confirmation),
        (route_confirmation,
            {
                "proceed_to_save_data": store_data,
                "extract_again": extract_data,
                "default": confirm_receipt_uploaded
            },
        ),
    ],
)
