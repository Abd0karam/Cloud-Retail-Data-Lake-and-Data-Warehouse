"""
Elmora (Al Mora) Real-Time Streaming Simulator for Microsoft Fabric Eventstream
==============================================================================
Streams 3 live event types into a single Fabric Eventstream Custom Endpoint:
  1. "call"  -> call_events_stream  (Queued / Answered / Abandoned calls + SLA)
  2. "aux"   -> agent_aux_stream    (Available / On_Call / ACW / Break / Lunch / Research / Coaching / Meeting)
  3. "order" -> order_events_stream (App / Web orders: Created / Confirmed / Cancelled + USD revenue)

Setup (once):
    pip install azure-eventhub

Usage:
    1. Paste your Fabric Eventstream "Connection string-primary key" below.
    2. Run: python almora_stream_simulator.py
    3. Press Ctrl+C to stop anytime.
"""

import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from azure.eventhub import EventHubProducerClient, EventData, TransportType

# ==============================================================================
# 1. FABRIC EVENTSTREAM CONNECTION STRINGS (3 Dedicated Eventstreams)
# ==============================================================================
CALLS_CONNECTION_STRING = os.environ.get("ALMORA_CALLS_CONN_STR", "<YOUR_CALLS_EVENTSTREAM_CONNECTION_STRING>")
AUX_CONNECTION_STRING = os.environ.get("ALMORA_AUX_CONN_STR", "<YOUR_AUX_EVENTSTREAM_CONNECTION_STRING>")
ORDERS_CONNECTION_STRING = os.environ.get("ALMORA_ORDERS_CONN_STR", "<YOUR_ORDERS_EVENTSTREAM_CONNECTION_STRING>")

# ==============================================================================
# 2. REAL ELMORA REFERENCE DATA (Seeded from Workforce_Roster, Queue_Setup, Product_Catalog)
# ==============================================================================
QUEUES = {
    "Q01": {
        "queue_id": "Q01",
        "queue_name": "Egypt | Arabic",
        "country": "Egypt",
        "sla_sec": 30
    },
    "Q02": {
        "queue_id": "Q02",
        "queue_name": "Spain | Spanish",
        "country": "Spain",
        "sla_sec": 30
    },
    "Q03": {
        "queue_id": "Q03",
        "queue_name": "Italy | Italian",
        "country": "Italy",
        "sla_sec": 30
    },
    "Q04": {
        "queue_id": "Q04",
        "queue_name": "Germany | German",
        "country": "Germany",
        "sla_sec": 30
    }
}

AGENTS = [
    {
        "agent_id": "AGT-1001",
        "agent_name": "Mostafa Bassem Wahba",
        "queue_id": "Q01",
        "team_leader": "Mostafa Omar Shaker",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1002",
        "agent_name": "Reem Sherif Khalil",
        "queue_id": "Q01",
        "team_leader": "Mostafa Omar Shaker",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1004",
        "agent_name": "Tamer Seif Badawy",
        "queue_id": "Q01",
        "team_leader": "Mostafa Omar Shaker",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1005",
        "agent_name": "Ramy Medhat Khalil",
        "queue_id": "Q01",
        "team_leader": "Mostafa Omar Shaker",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1006",
        "agent_name": "Magdy Beshoy Salama",
        "queue_id": "Q01",
        "team_leader": "Mostafa Omar Shaker",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1007",
        "agent_name": "Islam Seif Ragab",
        "queue_id": "Q01",
        "team_leader": "Mostafa Omar Shaker",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1008",
        "agent_name": "Lamiaa Amr Amin",
        "queue_id": "Q01",
        "team_leader": "Mostafa Omar Shaker",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1009",
        "agent_name": "Kirollos Gamal Ismail",
        "queue_id": "Q01",
        "team_leader": "Mostafa Omar Shaker",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1011",
        "agent_name": "Lamiaa Ashraf Shaker",
        "queue_id": "Q01",
        "team_leader": "Tamer Beshoy Elshafei",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1012",
        "agent_name": "Marwa Yassin Nasr",
        "queue_id": "Q01",
        "team_leader": "Tamer Beshoy Elshafei",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1013",
        "agent_name": "Ramy Beshoy El-Sayed",
        "queue_id": "Q01",
        "team_leader": "Tamer Beshoy Elshafei",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1014",
        "agent_name": "Habiba Ibrahim Farouk",
        "queue_id": "Q01",
        "team_leader": "Tamer Beshoy Elshafei",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1015",
        "agent_name": "Fady Khaled Mahrous",
        "queue_id": "Q01",
        "team_leader": "Tamer Beshoy Elshafei",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1016",
        "agent_name": "Fatma Amr Farouk",
        "queue_id": "Q01",
        "team_leader": "Tamer Beshoy Elshafei",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1019",
        "agent_name": "Basma Ehab Tawfik",
        "queue_id": "Q01",
        "team_leader": "Tamer Beshoy Elshafei",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1020",
        "agent_name": "Sara Ashraf Soliman",
        "queue_id": "Q01",
        "team_leader": "Tamer Beshoy Elshafei",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1021",
        "agent_name": "Dina Wael Fawzy",
        "queue_id": "Q01",
        "team_leader": "Salma Tarek Nasr",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1022",
        "agent_name": "Walid Walid Kamel",
        "queue_id": "Q01",
        "team_leader": "Salma Tarek Nasr",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1023",
        "agent_name": "Mohamed Yassin Abdelrahman",
        "queue_id": "Q01",
        "team_leader": "Salma Tarek Nasr",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1024",
        "agent_name": "Habiba Tarek Abdelaziz",
        "queue_id": "Q01",
        "team_leader": "Salma Tarek Nasr",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1025",
        "agent_name": "Fatma Ahmed Sabry",
        "queue_id": "Q01",
        "team_leader": "Salma Tarek Nasr",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1026",
        "agent_name": "Mina Ashraf Amin",
        "queue_id": "Q01",
        "team_leader": "Salma Tarek Nasr",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1028",
        "agent_name": "Reem Karim Osman",
        "queue_id": "Q01",
        "team_leader": "Salma Tarek Nasr",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1029",
        "agent_name": "Nour Mostafa Darwish",
        "queue_id": "Q01",
        "team_leader": "Salma Tarek Nasr",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1030",
        "agent_name": "Mariam Khaled Ismail",
        "queue_id": "Q01",
        "team_leader": "Salma Tarek Nasr",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1031",
        "agent_name": "Rawan Seif Nasr",
        "queue_id": "Q02",
        "team_leader": "Dina Mazen Khalil",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1032",
        "agent_name": "Islam Ali Mourad",
        "queue_id": "Q02",
        "team_leader": "Dina Mazen Khalil",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1033",
        "agent_name": "Adel Khaled Abdelaziz",
        "queue_id": "Q02",
        "team_leader": "Dina Mazen Khalil",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1034",
        "agent_name": "Abdelrahman Karim Elshafei",
        "queue_id": "Q02",
        "team_leader": "Dina Mazen Khalil",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1035",
        "agent_name": "Bassem Bassem Ismail",
        "queue_id": "Q02",
        "team_leader": "Dina Mazen Khalil",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1036",
        "agent_name": "Nourhan Ahmed Zayed",
        "queue_id": "Q02",
        "team_leader": "Dina Mazen Khalil",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1037",
        "agent_name": "Sondos Islam Mahrous",
        "queue_id": "Q02",
        "team_leader": "Dina Mazen Khalil",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1038",
        "agent_name": "Yasmine Karim Kamel",
        "queue_id": "Q02",
        "team_leader": "Dina Mazen Khalil",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1039",
        "agent_name": "Gamal Ibrahim Nasr",
        "queue_id": "Q02",
        "team_leader": "Dina Mazen Khalil",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1040",
        "agent_name": "Malak Mazen Shaker",
        "queue_id": "Q02",
        "team_leader": "Dina Mazen Khalil",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1042",
        "agent_name": "Nermeen Ehab Hegazy",
        "queue_id": "Q02",
        "team_leader": "Ehab Yassin Radwan",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1043",
        "agent_name": "Ehab Tarek Badawy",
        "queue_id": "Q02",
        "team_leader": "Ehab Yassin Radwan",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1044",
        "agent_name": "Gamal Abdelrahman Badawy",
        "queue_id": "Q02",
        "team_leader": "Ehab Yassin Radwan",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1045",
        "agent_name": "Nada Amr Darwish",
        "queue_id": "Q02",
        "team_leader": "Ehab Yassin Radwan",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1046",
        "agent_name": "Mahmoud Ibrahim Labib",
        "queue_id": "Q02",
        "team_leader": "Ehab Yassin Radwan",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1047",
        "agent_name": "Ashraf Fady Labib",
        "queue_id": "Q02",
        "team_leader": "Ehab Yassin Radwan",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1048",
        "agent_name": "Yassin Gamal El-Sayed",
        "queue_id": "Q02",
        "team_leader": "Ehab Yassin Radwan",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1049",
        "agent_name": "Ayman Bassem Ismail",
        "queue_id": "Q02",
        "team_leader": "Ehab Yassin Radwan",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1050",
        "agent_name": "Shaimaa Omar Ragab",
        "queue_id": "Q02",
        "team_leader": "Ehab Yassin Radwan",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1054",
        "agent_name": "Omar Ayman Nasr",
        "queue_id": "Q02",
        "team_leader": "Nada Bassem El-Sayed",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1055",
        "agent_name": "Farida Ziad Hamdy",
        "queue_id": "Q02",
        "team_leader": "Nada Bassem El-Sayed",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1056",
        "agent_name": "Ehab Islam Zaki",
        "queue_id": "Q02",
        "team_leader": "Nada Bassem El-Sayed",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1057",
        "agent_name": "Mona Mahmoud Radwan",
        "queue_id": "Q02",
        "team_leader": "Nada Bassem El-Sayed",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1059",
        "agent_name": "Nermeen Tarek Radwan",
        "queue_id": "Q02",
        "team_leader": "Nada Bassem El-Sayed",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1060",
        "agent_name": "Mina Fady Abdelrahman",
        "queue_id": "Q02",
        "team_leader": "Nada Bassem El-Sayed",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1062",
        "agent_name": "Mohamed Hassan Mourad",
        "queue_id": "Q03",
        "team_leader": "Tarek Magdy Yousef",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1063",
        "agent_name": "Ibrahim Gamal Salama",
        "queue_id": "Q03",
        "team_leader": "Tarek Magdy Yousef",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1065",
        "agent_name": "Hoda Samy Kamel",
        "queue_id": "Q03",
        "team_leader": "Tarek Magdy Yousef",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1066",
        "agent_name": "Heba Mostafa Naguib",
        "queue_id": "Q03",
        "team_leader": "Tarek Magdy Yousef",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1067",
        "agent_name": "Kirollos Ayman Salama",
        "queue_id": "Q03",
        "team_leader": "Tarek Magdy Yousef",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1068",
        "agent_name": "Mina Tamer Fawzy",
        "queue_id": "Q03",
        "team_leader": "Tarek Magdy Yousef",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1069",
        "agent_name": "Ali Bassem Zaki",
        "queue_id": "Q03",
        "team_leader": "Tarek Magdy Yousef",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1070",
        "agent_name": "Fatma Medhat Zaki",
        "queue_id": "Q03",
        "team_leader": "Tarek Magdy Yousef",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1071",
        "agent_name": "Beshoy Ahmed Lotfy",
        "queue_id": "Q03",
        "team_leader": "Ramy Wael Gaber",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1072",
        "agent_name": "Ali Gamal Ismail",
        "queue_id": "Q03",
        "team_leader": "Ramy Wael Gaber",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1073",
        "agent_name": "Fatma Ibrahim Wahba",
        "queue_id": "Q03",
        "team_leader": "Ramy Wael Gaber",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1074",
        "agent_name": "Samar Hossam Fouad",
        "queue_id": "Q03",
        "team_leader": "Ramy Wael Gaber",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1075",
        "agent_name": "Mariam Ehab Gaber",
        "queue_id": "Q03",
        "team_leader": "Ramy Wael Gaber",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1076",
        "agent_name": "Kirollos Islam Fawzy",
        "queue_id": "Q03",
        "team_leader": "Ramy Wael Gaber",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1078",
        "agent_name": "Rania Khaled Khalil",
        "queue_id": "Q03",
        "team_leader": "Ramy Wael Gaber",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1079",
        "agent_name": "Hany Samy Mansour",
        "queue_id": "Q03",
        "team_leader": "Ramy Wael Gaber",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1080",
        "agent_name": "Nourhan Hany Kamel",
        "queue_id": "Q03",
        "team_leader": "Ramy Wael Gaber",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1081",
        "agent_name": "Kirollos Samy Sabry",
        "queue_id": "Q03",
        "team_leader": "Nour Magdy Gaber",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1082",
        "agent_name": "Hana Kirollos Naguib",
        "queue_id": "Q03",
        "team_leader": "Nour Magdy Gaber",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1083",
        "agent_name": "Nada Nabil Morsy",
        "queue_id": "Q03",
        "team_leader": "Nour Magdy Gaber",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1086",
        "agent_name": "Shaimaa Nabil Tawfik",
        "queue_id": "Q03",
        "team_leader": "Nour Magdy Gaber",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1087",
        "agent_name": "Mazen Magdy Soliman",
        "queue_id": "Q03",
        "team_leader": "Nour Magdy Gaber",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1088",
        "agent_name": "Khaled Walid Morsy",
        "queue_id": "Q03",
        "team_leader": "Nour Magdy Gaber",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1089",
        "agent_name": "Menna Wael Hamdy",
        "queue_id": "Q03",
        "team_leader": "Nour Magdy Gaber",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1090",
        "agent_name": "Marwa Magdy Elshafei",
        "queue_id": "Q03",
        "team_leader": "Nour Magdy Gaber",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1091",
        "agent_name": "Menna Ashraf Shaker",
        "queue_id": "Q04",
        "team_leader": "Beshoy Omar Kamel",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1092",
        "agent_name": "Adel Mahmoud Morsy",
        "queue_id": "Q04",
        "team_leader": "Beshoy Omar Kamel",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1093",
        "agent_name": "Mariam Abdelrahman El-Sayed",
        "queue_id": "Q04",
        "team_leader": "Beshoy Omar Kamel",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1095",
        "agent_name": "Ziad Magdy Darwish",
        "queue_id": "Q04",
        "team_leader": "Beshoy Omar Kamel",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1096",
        "agent_name": "Omar Magdy Sabry",
        "queue_id": "Q04",
        "team_leader": "Beshoy Omar Kamel",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1097",
        "agent_name": "Nourhan Hany Abdelrahman",
        "queue_id": "Q04",
        "team_leader": "Beshoy Omar Kamel",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1098",
        "agent_name": "Magdy Ahmed Mourad",
        "queue_id": "Q04",
        "team_leader": "Beshoy Omar Kamel",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1099",
        "agent_name": "Hany Ehab Elshafei",
        "queue_id": "Q04",
        "team_leader": "Beshoy Omar Kamel",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1100",
        "agent_name": "Nada Magdy Nasr",
        "queue_id": "Q04",
        "team_leader": "Beshoy Omar Kamel",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1101",
        "agent_name": "Ayman Tarek Lotfy",
        "queue_id": "Q04",
        "team_leader": "Amira Magdy Gaber",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1102",
        "agent_name": "Medhat Walid Tawfik",
        "queue_id": "Q04",
        "team_leader": "Amira Magdy Gaber",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1104",
        "agent_name": "Karim Karim Hegazy",
        "queue_id": "Q04",
        "team_leader": "Amira Magdy Gaber",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1105",
        "agent_name": "Mona Tarek Hamdy",
        "queue_id": "Q04",
        "team_leader": "Amira Magdy Gaber",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1106",
        "agent_name": "Esraa Ziad Nasr",
        "queue_id": "Q04",
        "team_leader": "Amira Magdy Gaber",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1107",
        "agent_name": "Yasmine Tarek Sabry",
        "queue_id": "Q04",
        "team_leader": "Amira Magdy Gaber",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1109",
        "agent_name": "Rania Mahmoud Tawfik",
        "queue_id": "Q04",
        "team_leader": "Amira Magdy Gaber",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1110",
        "agent_name": "Salma Islam Reda",
        "queue_id": "Q04",
        "team_leader": "Amira Magdy Gaber",
        "lob": "Accessories"
    },
    {
        "agent_id": "AGT-1111",
        "agent_name": "Dina Tamer Salama",
        "queue_id": "Q04",
        "team_leader": "Menna Wael Ismail",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1112",
        "agent_name": "Samar Mohamed Farouk",
        "queue_id": "Q04",
        "team_leader": "Menna Wael Ismail",
        "lob": "Audio"
    },
    {
        "agent_id": "AGT-1113",
        "agent_name": "Youssef Fady Darwish",
        "queue_id": "Q04",
        "team_leader": "Menna Wael Ismail",
        "lob": "TVs"
    },
    {
        "agent_id": "AGT-1114",
        "agent_name": "Adel Gamal Zayed",
        "queue_id": "Q04",
        "team_leader": "Menna Wael Ismail",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1115",
        "agent_name": "Malak Ramy Tawfik",
        "queue_id": "Q04",
        "team_leader": "Menna Wael Ismail",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1117",
        "agent_name": "Fady Amr Kamel",
        "queue_id": "Q04",
        "team_leader": "Menna Wael Ismail",
        "lob": "Smartphones"
    },
    {
        "agent_id": "AGT-1119",
        "agent_name": "Nada Seif Labib",
        "queue_id": "Q04",
        "team_leader": "Menna Wael Ismail",
        "lob": "Laptops"
    },
    {
        "agent_id": "AGT-1120",
        "agent_name": "Tarek Mostafa Morsy",
        "queue_id": "Q04",
        "team_leader": "Menna Wael Ismail",
        "lob": "Laptops"
    }
]

PRODUCTS = [
    {
        "product_name": "Lumio 32\" HD TV",
        "category": "TVs",
        "unit_price": 179.0
    },
    {
        "product_name": "Lumio 43\" 4K TV",
        "category": "TVs",
        "unit_price": 329.0
    },
    {
        "product_name": "Lumio 50\" 4K TV",
        "category": "TVs",
        "unit_price": 429.0
    },
    {
        "product_name": "Lumio 55\" QLED TV",
        "category": "TVs",
        "unit_price": 599.0
    },
    {
        "product_name": "Lumio 75\" QLED TV",
        "category": "TVs",
        "unit_price": 1199.0
    },
    {
        "product_name": "Lumio 55\" OLED TV",
        "category": "TVs",
        "unit_price": 899.0
    },
    {
        "product_name": "Lumio 65\" OLED TV",
        "category": "TVs",
        "unit_price": 1299.0
    },
    {
        "product_name": "Lumio 77\" OLED TV",
        "category": "TVs",
        "unit_price": 2199.0
    },
    {
        "product_name": "Lumio Mini 24\" Smart TV",
        "category": "TVs",
        "unit_price": 139.0
    },
    {
        "product_name": "Tavira Air 13 Laptop",
        "category": "Laptops",
        "unit_price": 749.0
    },
    {
        "product_name": "Tavira Air 14 Laptop",
        "category": "Laptops",
        "unit_price": 829.0
    },
    {
        "product_name": "Tavira Pro 14 Laptop",
        "category": "Laptops",
        "unit_price": 1199.0
    },
    {
        "product_name": "Tavira Pro 16 Laptop",
        "category": "Laptops",
        "unit_price": 1599.0
    },
    {
        "product_name": "Tavira Study 15 ",
        "category": "Laptops",
        "unit_price": 499.0
    },
    {
        "product_name": "Tavira Study 14 Laptop",
        "category": "Laptops",
        "unit_price": 449.0
    },
    {
        "product_name": "Tavira Creator 16 Laptop",
        "category": "Laptops",
        "unit_price": 1899.0
    },
    {
        "product_name": "Tavira Gamer 15 Laptop",
        "category": "Laptops",
        "unit_price": 1399.0
    },
    {
        "product_name": "Tavira Gamer 17 Laptop",
        "category": "Laptops",
        "unit_price": 1799.0
    },
    {
        "product_name": "Tavira Lite 11 Laptop",
        "category": "Laptops",
        "unit_price": 299.0
    },
    {
        "product_name": "Kiro One 5G Phone",
        "category": "Smartphones",
        "unit_price": 299.0
    },
    {
        "product_name": "Kiro One Plus Phone",
        "category": "Smartphones",
        "unit_price": 449.0
    },
    {
        "product_name": "Kiro Pro 128GB Phone",
        "category": "Smartphones",
        "unit_price": 699.0
    },
    {
        "product_name": "Kiro Pro Max 256GB Phone",
        "category": "Smartphones",
        "unit_price": 999.0
    },
    {
        "product_name": "Kiro Mini Phone",
        "category": "Smartphones",
        "unit_price": 249.0
    },
    {
        "product_name": "Kiro Camera Edition Phone",
        "category": "Smartphones",
        "unit_price": 799.0
    },
    {
        "product_name": "Kiro Essential Phone",
        "category": "Smartphones",
        "unit_price": 129.0
    },
    {
        "product_name": "Zeno Wireless Earbuds",
        "category": "Audio",
        "unit_price": 69.0
    },
    {
        "product_name": "Zeno Bluetooth Speaker",
        "category": "Audio",
        "unit_price": 59.0
    },
    {
        "product_name": "Zeno Soundbar 2.1",
        "category": "Audio",
        "unit_price": 149.0
    },
    {
        "product_name": "Zeno Over-Ear Headphones",
        "category": "Audio",
        "unit_price": 99.0
    },
    {
        "product_name": "Zeno Smart Home Speaker",
        "category": "Audio",
        "unit_price": 79.0
    },
    {
        "product_name": "Zeno Wireless Mouse",
        "category": "Accessories",
        "unit_price": 24.9
    },
    {
        "product_name": "Zeno Mechanical Keyboard",
        "category": "Accessories",
        "unit_price": 79.0
    },
    {
        "product_name": "Zeno USB-C Hub 7-in-1",
        "category": "Accessories",
        "unit_price": 54.0
    },
    {
        "product_name": "Zeno HDMI Cable 2m",
        "category": "Accessories",
        "unit_price": 11.99
    },
    {
        "product_name": "Zeno 65W Fast Charger",
        "category": "Accessories",
        "unit_price": 34.5
    },
    {
        "product_name": "Zeno Power Bank 20000mAh",
        "category": "Accessories",
        "unit_price": 39.9
    },
    {
        "product_name": "Zeno Laptop Sleeve 15\"",
        "category": "Accessories",
        "unit_price": 21.5
    },
    {
        "product_name": "Zeno Phone Case",
        "category": "Accessories",
        "unit_price": 19.9
    },
    {
        "product_name": "Zeno USB-C Cable 1m",
        "category": "Accessories",
        "unit_price": 9.99
    }
]

AUX_STATES = [
    ("Available", 0.30),
    ("On_Call",   0.35),
    ("ACW",       0.10),
    ("Break",     0.08),
    ("Lunch",     0.05),
    ("Research",  0.05),
    ("Coaching",  0.04),
    ("Meeting",   0.03),
]

PAYMENT_METHODS = ["Card", "COD", "Wallet"]
ORDER_CHANNELS = ["App", "Web"]

agent_current_state = {a["agent_id"]: random.choice(["Available", "On_Call", "Break"]) for a in AGENTS}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def weighted_choice(options):
    items, weights = zip(*options)
    return random.choices(items, weights=weights, k=1)[0]


def generate_call_event() -> dict:
    q = random.choice(list(QUEUES.values()))
    q_agents = [a for a in AGENTS if a["queue_id"] == q["queue_id"]] or AGENTS
    agent = random.choice(q_agents)

    status = random.choices(["Answered", "Queued", "Abandoned"], weights=[0.72, 0.20, 0.08], k=1)[0]
    channel = random.choices(["Phone", "Chat"], weights=[0.78, 0.22], k=1)[0]

    if status == "Answered":
        wait_sec = random.choices(
            [random.randint(3, 28), random.randint(31, 95)],
            weights=[0.82, 0.18],
            k=1,
        )[0]
        talk_sec = random.randint(90, 480)
        hold_sec = random.choices([0, random.randint(10, 90)], weights=[0.7, 0.3], k=1)[0]
        agent_id = agent["agent_id"]
        tl = agent["team_leader"]
    elif status == "Queued":
        wait_sec = random.randint(2, 45)
        talk_sec = 0
        hold_sec = 0
        agent_id = ""
        tl = agent["team_leader"]
    else:  # Abandoned
        wait_sec = random.randint(32, 180)
        talk_sec = 0
        hold_sec = 0
        agent_id = ""
        tl = agent["team_leader"]

    return {
        "event_type": "call",
        "EventTime": utc_now_iso(),
        "Call_ID": f"CALL-{uuid.uuid4().hex[:8].upper()}",
        "Queue_ID": q["queue_id"],
        "Queue_Name": q["queue_name"],
        "Channel": channel,
        "Call_Status": status,
        "Agent_ID": agent_id,
        "Team_Leader": tl,
        "Wait_Seconds": wait_sec,
        "Talk_Seconds": talk_sec,
        "Hold_Seconds": hold_sec,
        "Within_SLA": wait_sec <= q["sla_sec"],
    }


def generate_aux_event() -> dict:
    agent = random.choice(AGENTS)
    prev_state = agent_current_state[agent["agent_id"]]
    new_state = weighted_choice(AUX_STATES)
    agent_current_state[agent["agent_id"]] = new_state

    return {
        "EventTime": utc_now_iso(),
        "Agent_ID": agent["agent_id"],
        "Agent_Name": agent["agent_name"],
        "Team_Leader": agent["team_leader"],
        "LOB": agent["lob"],
        "Queue_ID": agent["queue_id"],
        "Aux_State": new_state,
        "Previous_State": prev_state,
        "State_Duration_Sec": random.randint(30, 900),
    }


def generate_order_event() -> dict:
    q = random.choice(list(QUEUES.values()))
    prod = random.choice(PRODUCTS)
    qty = random.choices([1, 2, 3], weights=[0.75, 0.20, 0.05], k=1)[0]
    total = round(prod["unit_price"] * qty, 2)
    channel = random.choices(ORDER_CHANNELS, weights=[0.55, 0.45], k=1)[0]
    status = random.choices(["Confirmed", "Created", "Cancelled"], weights=[0.74, 0.18, 0.08], k=1)[0]

    return {
        "EventTime": utc_now_iso(),
        "Order_ID": f"ORD-{uuid.uuid4().hex[:8].upper()}",
        "Channel": channel,
        "Order_Status": status,
        "Country": q["country"],
        "Product_Category": prod["category"],
        "Product_Name": prod["product_name"],
        "Quantity": qty,
        "Unit_Price_USD": prod["unit_price"],
        "Total_Amount_USD": total,
        "Payment_Method": random.choice(PAYMENT_METHODS),
    }


def send_events(producer: EventHubProducerClient, events: list[dict]) -> None:
    if not events:
        return
    batch = producer.create_batch()
    for ev in events:
        batch.add(EventData(json.dumps(ev)))
    producer.send_batch(batch)


def main():
    calls_producer = EventHubProducerClient.from_connection_string(
        conn_str=CALLS_CONNECTION_STRING,
        transport_type=TransportType.AmqpOverWebsocket,
    )
    aux_producer = EventHubProducerClient.from_connection_string(
        conn_str=AUX_CONNECTION_STRING,
        transport_type=TransportType.AmqpOverWebsocket,
    )
    orders_producer = EventHubProducerClient.from_connection_string(
        conn_str=ORDERS_CONNECTION_STRING,
        transport_type=TransportType.AmqpOverWebsocket,
    )

    print("Connected to all 3 Fabric Eventstreams (Calls, Aux, Orders)! Streaming live... (Press Ctrl+C to stop)")

    batch_num = 0
    try:
        with calls_producer, aux_producer, orders_producer:
            while True:
                batch_num += 1
                call_events = [generate_call_event() for _ in range(random.randint(2, 4))]
                aux_events = [generate_aux_event() for _ in range(random.randint(2, 3))]
                order_events = [generate_order_event() for _ in range(random.randint(1, 3))]

                send_events(calls_producer, call_events)
                send_events(aux_producer, aux_events)
                send_events(orders_producer, order_events)

                print(
                    f"[Batch #{batch_num:04d} | {datetime.now().strftime('%H:%M:%S')}] "
                    f"Calls: {len(call_events)}, Aux: {len(aux_events)}, Orders: {len(order_events)}"
                )
                time.sleep(2)
    except KeyboardInterrupt:
        print("\nStream stopped by user.")


if __name__ == "__main__":
    main()
