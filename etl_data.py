import pandas as pd
import time
from sqlalchemy import create_engine, text
from neo4j import GraphDatabase

print("=== [ETL] STEP 1: Reading and preparing CSV files ===")

# --- 1. AIRPORTS ---
df_airports = pd.read_csv("airports.csv")
df_airports_final = df_airports[[
    'id', 'type', 'name', 'latitude_deg', 'longitude_deg', 
    'continent', 'iso_country', 'iso_region', 'municipality', 'icao_code', 'iata_code'
]].copy().drop_duplicates(subset=['id'])

# --- 2. AIRLINES ---
df_airlines = pd.read_csv("airlines.csv")
df_airlines_final = df_airlines[[
    'airline_id', 'airline_name', 'iata_code', 'icao_code', 'country', 'active'
]].copy().drop_duplicates(subset=['airline_id'])

# --- 3. ROUTES ---
df_routes = pd.read_csv("routes.csv")
df_routes_final = df_routes[[
    'airline_iata', 'src_iata', 'dst_iata', 'stops', 'equipment', 'distance_km'
]].copy()

# ID Mapping for database integrity
mapping_airport_id = dict(zip(df_airports_final['iata_code'], df_airports_final['id']))
mapping_airline_id = dict(zip(df_airlines_final['iata_code'], df_airlines_final['airline_id']))

df_routes_final['src_id'] = df_routes_final['src_iata'].map(mapping_airport_id)
df_routes_final['dst_id'] = df_routes_final['dst_iata'].map(mapping_airport_id)
df_routes_final['airline_id'] = df_routes_final['airline_iata'].map(mapping_airline_id)

df_routes_final = df_routes_final.dropna(subset=['src_id', 'dst_id', 'airline_id'])
df_routes_final = df_routes_final.astype({'src_id': int, 'dst_id': int, 'airline_id': int})

print(f"-> Data ready.\nAirports: {len(df_airports_final)}\nAirlines: {len(df_airlines_final)}\nRoutes: {len(df_routes_final)}")


# ==============================================================================
# STEP 2: POSTGRESQL (Tables and constraints setup)
# ==============================================================================
print("\n=== [ETL] STEP 2: Writing data to PostgreSQL ===")
PASSWORD_POSTGRES = "progettodata" 
pg_engine = create_engine(f'postgresql://postgres:{PASSWORD_POSTGRES}@localhost:5432/flights_db')

start_postgres = time.time()

try:
    # Automatic drop schema to guarantee a clean environment
    with pg_engine.connect() as conn:
        print("[PostgreSQL] Resetting old tables (CASCADE)...")
        conn.execute(text("DROP TABLE IF EXISTS routes CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS airlines CASCADE;"))
        conn.execute(text("DROP TABLE IF EXISTS airports CASCADE;"))
        conn.execute(text("COMMIT;"))

    # Populate tables using Pandas
    df_airports_final.to_sql('airports', pg_engine, if_exists='replace', index=False)
    df_airlines_final.to_sql('airlines', pg_engine, if_exists='replace', index=False)
    
    df_routes_postg = df_routes_final[['airline_id', 'src_id', 'dst_id', 'stops', 'equipment', 'distance_km']]
    df_routes_postg.to_sql('routes', pg_engine, if_exists='replace', index=False)
    
    # Rebuilding relational constraints
    with pg_engine.connect() as conn:
        print("[PostgreSQL] Configuring Primary Keys...")
        conn.execute(text("ALTER TABLE airports ADD PRIMARY KEY (id);"))
        conn.execute(text("ALTER TABLE airlines ADD PRIMARY KEY (airline_id);"))
        
        print("[PostgreSQL] Configuring Foreign Key Constraints...")
        conn.execute(text("ALTER TABLE routes ADD CONSTRAINT fk_src FOREIGN KEY (src_id) REFERENCES airports(id);"))
        conn.execute(text("ALTER TABLE routes ADD CONSTRAINT fk_dst FOREIGN KEY (dst_id) REFERENCES airports(id);"))
        conn.execute(text("ALTER TABLE routes ADD CONSTRAINT fk_airline FOREIGN KEY (airline_id) REFERENCES airlines(airline_id);"))
        conn.execute(text("COMMIT;"))
    
    tempo_postgres = time.time() - start_postgres
    print(f"==> [TIMER] PostgreSQL finished in: {tempo_postgres:.2f} seconds")
except Exception as e:
    print(f"[ERROR PostgreSQL]: {e}")
    tempo_postgres = None


# ==============================================================================
# STEP 3: NEO4J (Graph database setup and index optimization)
# ==============================================================================
print("\n=== [ETL] STEP 3: Writing data to Neo4j ===")
neo4j_driver = GraphDatabase.driver("neo4j://127.0.0.1:7687", auth=("neo4j", "progettodata"))

def load_to_neo4j():
    global tempo_neo4j
    start_neo4j = time.time()
    
    try:
        with neo4j_driver.session() as session:
            # Clear graph database to ensure clean benchmarking
            print("[Neo4j] Resetting database (removing old nodes and relationships)...")
            session.run("MATCH (n) DETACH DELETE n")
            
            # Check and create standard indexes automatically
            print("[Neo4j] Checking and creating indexes dynamically...")
            session.run("CREATE INDEX INDEX_AIRPORT_ID IF NOT EXISTS FOR (a:Airport) ON (a.id)")
            session.run("CREATE INDEX INDEX_AIRLINE_ID IF NOT EXISTS FOR (al:Airline) ON (al.airline_id)")
            
            # 1. Airport Nodes
            print("[Neo4j] Inserting (:Airport) nodes...")
            airport_records = df_airports_final.to_dict('records')
            session.run('''
                UNWIND $records AS record
                MERGE (a:Airport {id: toInteger(record.id)})
                ON CREATE SET a += {
                    type: record.type, name: record.name, latitude_deg: toFloat(record.latitude_deg),
                    longitude_deg: toFloat(record.longitude_deg), continent: record.continent,
                    iso_country: record.iso_country, iso_region: record.iso_region,
                    municipality: record.municipality, icao_code: record.icao_code, iata_code: record.iata_code
                }
            ''', records=airport_records)

            # 2. Airline Nodes
            print("[Neo4j] Inserting (:Airline) nodes...")
            airline_records = df_airlines_final.to_dict('records')
            session.run('''
                UNWIND $records AS record
                MERGE (al:Airline {airline_id: toInteger(record.airline_id)})
                ON CREATE SET al += {
                    airline_name: record.airline_name, iata_code: record.iata_code,
                    icao_code: record.icao_code, country: record.country, active: record.active
                }
            ''', records=airline_records)

            # 3. Relationship Creation
            print("[Neo4j] Generating graph relationships... Please wait...")
            route_records = df_routes_final.to_dict('records')
            
            session.run('''
                UNWIND $records AS record
                MATCH (orig:Airport {id: record.src_id})
                MATCH (dest:Airport {id: record.dst_id})
                MATCH (al:Airline {airline_id: record.airline_id})
                
                CREATE (orig)-[f:FLIGHT_TO {
                    stops: toInteger(record.stops),
                    equipment: record.equipment,
                    distance_km: toInteger(record.distance_km)
                }]->(dest)
                
                MERGE (al)-[:OPERATES_FROM]->(orig)
            ''', records=route_records)
            
        tempo_neo4j = time.time() - start_neo4j
        print(f"==> [TIMER] Neo4j finished in: {tempo_neo4j:.2f} seconds")
    except Exception as e:
        print(f"[ERROR Neo4j]: {e}")
        tempo_neo4j = None
    finally:
        neo4j_driver.close()

load_to_neo4j()

# ==============================================================================
# FINAL REPORT
# ==============================================================================
print("\n=============================================================")
print("===                LOADING TIME SUMMARY                     ===")
print("=============================================================")
if tempo_postgres:
    print(f"Total Time PostgreSQL : {tempo_postgres:.2f} seconds")
if tempo_neo4j:
    print(f"Total Time Neo4j      : {tempo_neo4j:.2f} seconds")
print("=============================================================")
print("=== ETL PROCESS COMPLETED! DATABASES CONFIGURED AND READY ===")