from flask import Flask, jsonify
from flask_cors import CORS
import mysql.connector

app = Flask(__name__)
CORS(app)

def get_db_connection():
    return mysql.connector.connect(
        host="localhost",
        user="root",
        password="pari@0506",   
        database="stock_db"
    )

@app.route('/stocks')
def get_stocks():
    conn = get_db_connection()   # 🔥 NEW connection each time
    cur = conn.cursor()

    cur.execute("""
        SELECT symbol, close, ma5, ma10 
        FROM stocks 
        ORDER BY id DESC 
        LIMIT 20
    """)

    rows = cur.fetchall()

    cur.close()
    conn.close()   # 🔥 close after use

    result = []
    for row in rows:
        result.append({
            "symbol": row[0],
            "close": row[1],
            "ma5": row[2],
            "ma10": row[3]
        })

    return jsonify(result)

if __name__ == "__main__":
    app.run(debug=True)