import time
from sqlalchemy import create_engine, text
from neo4j import GraphDatabase
from tabulate import tabulate

# ==============================================================================
# DATABASE CONFIGURATIONS
# ==============================================================================
PASSWORD_POSTGRES = 'progettodata'
DB_NAME = 'flights_db'
NEO4J_URI = 'neo4j://127.0.0.1:7687'
NEO4J_AUTH = ('neo4j', 'progettodata')

# Number of executions per query to calculate the mathematical average (Warm Cache)
NUM_RUNS = 5

# Initialize native database connections
pg_engine = create_engine(f'postgresql://postgres:{PASSWORD_POSTGRES}@localhost:5432/{DB_NAME}')
neo4j_driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)

# ==============================================================================
# BENCHMARK RUNNER FUNCTIONS
# ==============================================================================
def run_postgres_query(query_string):
    """Executes a SQL query multiple times and computes the average execution time.
    Configures a native 3-minute database statement timeout."""
    times = []
    with pg_engine.connect() as conn:
        # Set database-level timeout to 3 minutes (180,000 milliseconds)
        conn.execute(text('SET statement_timeout = 180000;'))
        for _ in range(NUM_RUNS):
            start = time.time()
            conn.execute(text(query_string)).fetchall()
            end = time.time()
            times.append(end - start)
    return (sum(times) / NUM_RUNS) * 1000

def run_neo4j_query(query_string):
    """Executes a Cypher query multiple times and computes the average execution time."""
    times = []
    with neo4j_driver.session() as session:
        for _ in range(NUM_RUNS):
            start = time.time()
            session.run(query_string).consume()
            end = time.time()
            times.append(end - start)
    return (sum(times) / NUM_RUNS) * 1000

print('=============================================================')
print('=== [BENCHMARK] Preparing Workload Queries                 ===')
print('=============================================================')

# --- LEVEL 1: Simple Attribute Scan with Categorical Filter (Easy) ---
sql_l1 = """SELECT * FROM airports WHERE type = 'large_airport' AND iso_country = 'US';"""
cypher_l1 = """MATCH (a:Airport) WHERE a.type = 'large_airport' AND a.iso_country = 'US' RETURN a;"""

# --- LEVEL 2: Global Aggregation without Join (Easy) ---
sql_l2 = """SELECT continent, COUNT(*) AS totale FROM airports GROUP BY continent;"""
cypher_l2 = """MATCH (a:Airport) RETURN a.continent, count(a) AS totale;"""

# --- LEVEL 3: Multi-Join with Sorting & Limits (Medium) ---
sql_l3 = """SELECT a.iata_code AS src_airport, COUNT(*) AS num_flights FROM routes r JOIN airports a ON r.src_id = a.id JOIN airlines al ON r.airline_id = al.airline_id WHERE a.iso_country = 'IT' AND al.active = 'Y' GROUP BY a.iata_code ORDER BY num_flights DESC LIMIT 10;"""
cypher_l3 = """MATCH (orig:Airport {iso_country: 'IT'})-[r:FLIGHT_TO]->(:Airport) MATCH (al:Airline {active: 'Y'})-[:OPERATES_FROM]->(orig) WHERE r.stops IS NOT NULL RETURN orig.iata_code AS src_airport, count(r) AS num_flights ORDER BY num_flights DESC LIMIT 10;"""

# --- LEVEL 4: Semantic Subquery / Structural Relational Filtering (Medium) ---
sql_l4 = """SELECT DISTINCT a.iata_code AS dst_airport FROM routes r JOIN airports a ON r.dst_id = a.id WHERE r.airline_id IN (SELECT airline_id FROM airlines WHERE country = 'Italy');"""
cypher_l4 = """MATCH (al:Airline {country: 'Italy'}) MATCH (:Airport)-[r:FLIGHT_TO]->(dest:Airport) WHERE r.stops IS NOT NULL AND (al)-[:OPERATES_FROM]->(:Airport) RETURN DISTINCT dest.iata_code AS dst_airport;"""

# --- LEVEL 5: Fixed Depth 2-Hop Traversal / Multi-Table Self-Join (Complex) ---
sql_l5 = """SELECT a1.iata_code AS partenza, a2.iata_code AS scalo, a3.iata_code AS destinazione, (r1.distance_km + r2.distance_km) AS distanza_totale FROM routes r1 JOIN routes r2 ON r1.dst_id = r2.src_id JOIN airports a1 ON r1.src_id = a1.id JOIN airports a2 ON r1.dst_id = a2.id JOIN airports a3 ON r2.dst_id = a3.id WHERE a1.iata_code = 'FCO' AND a3.iata_code = 'JFK';"""
cypher_l5 = """MATCH (orig:Airport {iata_code: 'FCO'})-[r1:FLIGHT_TO]->(scalo:Airport)-[r2:FLIGHT_TO]->(dest:Airport {iata_code: 'JFK'}) RETURN orig.iata_code AS partenza, scalo.iata_code AS scalo, dest.iata_code AS destinazione, (r1.distance_km + r2.distance_km) AS distanza_totale;"""

# --- LEVEL 6: Recursive Shortest Path / Breadth-First Graph Search (Complex) ---
sql_l6 = """WITH RECURSIVE flight_path AS (SELECT src_id, dst_id, 1 AS scali, ARRAY[src_id, dst_id] AS percorso FROM routes WHERE src_id = (SELECT id FROM airports WHERE iata_code = 'FCO') UNION ALL SELECT fp.src_id, r.dst_id, fp.scali + 1, fp.percorso || r.dst_id FROM flight_path fp JOIN routes r ON fp.dst_id = r.src_id WHERE fp.scali < 3 AND NOT (r.dst_id = ANY(fp.percorso))) SELECT ARRAY(SELECT iata_code FROM airports WHERE id = ANY(percorso)) AS percorso, scali FROM flight_path WHERE dst_id = (SELECT id FROM airports WHERE iata_code = 'SYD') ORDER BY scali ASC LIMIT 1;"""
cypher_l6 = """MATCH (orig:Airport {iata_code: 'FCO'}), (dest:Airport {iata_code: 'SYD'}) MATCH p = shortestPath((orig)-[:FLIGHT_TO*..5]->(dest)) RETURN [n IN nodes(p) | n.iata_code] AS percorso, length(p) AS scali;"""

# --- LEVEL 7: Unbounded Global Recursive Network (Stress Test) ---
sql_l7 = """
    WITH RECURSIVE global_network AS (
        SELECT src_id, dst_id, 1 AS depth, ARRAY[src_id, dst_id] AS path
        FROM routes
      UNION ALL
        SELECT gn.src_id, r.dst_id, gn.depth + 1, gn.path || r.dst_id
        FROM global_network gn
        JOIN routes r ON gn.dst_id = r.src_id
        WHERE gn.depth < 4 AND NOT (r.dst_id = ANY(gn.path))
    )
    SELECT src_id, COUNT(DISTINCT dst_id) AS total_reachable
    FROM global_network
    GROUP BY src_id
    ORDER BY total_reachable DESC
    LIMIT 5;
"""
cypher_l7 = """
    MATCH (orig:Airport)-[:FLIGHT_TO*1..4]->(dest:Airport)
    RETURN orig.iata_code AS src_airport, count(DISTINCT dest) AS total_reachable
    ORDER BY total_reachable DESC
    LIMIT 5;
"""


# ==============================================================================
# PERFORMANCE RUNNER EXECUTION
# ==============================================================================
print("\n=== [BENCHMARK] Executing Performance Runs (Averaging over 5 executions) ===")

print("-> Running Level 1...")
t_pg_l1 = run_postgres_query(sql_l1)
t_neo_l1 = run_neo4j_query(cypher_l1)

print("-> Running Level 2...")
t_pg_l2 = run_postgres_query(sql_l2)
t_neo_l2 = run_neo4j_query(cypher_l2)

print("-> Running Level 3...")
t_pg_l3 = run_postgres_query(sql_l3)
t_neo_l3 = run_neo4j_query(cypher_l3)

print("-> Running Level 4...")
t_pg_l4 = run_postgres_query(sql_l4)
t_neo_l4 = run_neo4j_query(cypher_l4)

print("-> Running Level 5...")
t_pg_l5 = run_postgres_query(sql_l5)
t_neo_l5 = run_neo4j_query(cypher_l5)

print("-> Running Level 6...")
try:
    t_pg_l6 = run_postgres_query(sql_l6)
except Exception as e:
    print('   [!] PostgreSQL Level 6 query exceeded timeout limit (3 minutes).')
    t_pg_l6 = float('inf')
t_neo_l6 = run_neo4j_query(cypher_l6)

print("-> Running Level 7...")
try:
    t_pg_l7 = run_postgres_query(sql_l7)
except Exception as e:
    print('   [!] PostgreSQL Level 7 query exceeded timeout limit (3 minutes).')
    t_pg_l7 = float('inf')
t_neo_l7 = run_neo4j_query(cypher_l7)

neo4j_driver.close()


# ==============================================================================
# REPORT GENERATION & DISPLAY
# ==============================================================================
print('\n=============================================================')
print('===              BENCHMARK PERFORMANCE REPORT             ===')
print('=============================================================')

table_data = [
    ['Level 1: Categorical Scan', f'{t_pg_l1:.2f} ms' if t_pg_l1 != float('inf') else 'TIMEOUT', f'{t_neo_l1:.2f} ms', f'{t_pg_l1/t_neo_l1:.2f}x' if t_pg_l1 != float('inf') else 'WINNER: Neo4j'],
    ['Level 2: Global Aggregation', f'{t_pg_l2:.2f} ms' if t_pg_l2 != float('inf') else 'TIMEOUT', f'{t_neo_l2:.2f} ms', f'{t_pg_l2/t_neo_l2:.2f}x' if t_pg_l2 != float('inf') else 'WINNER: Neo4j'],
    ['Level 3: Multi-Join Top 10', f'{t_pg_l3:.2f} ms' if t_pg_l3 != float('inf') else 'TIMEOUT', f'{t_neo_l3:.2f} ms', f'{t_pg_l3/t_neo_l3:.2f}x' if t_pg_l3 != float('inf') else 'WINNER: Neo4j'],
    ['Level 4: Semantic Subquery', f'{t_pg_l4:.2f} ms' if t_pg_l4 != float('inf') else 'TIMEOUT', f'{t_neo_l4:.2f} ms', f'{t_pg_l4/t_neo_l4:.2f}x' if t_pg_l4 != float('inf') else 'WINNER: Neo4j'],
    ['Level 5: 2-Hop Traversal', f'{t_pg_l5:.2f} ms' if t_pg_l5 != float('inf') else 'TIMEOUT', f'{t_neo_l5:.2f} ms', f'{t_pg_l5/t_neo_l5:.2f}x' if t_pg_l5 != float('inf') else 'WINNER: Neo4j'],
    [
        'Level 6: Recursive Shortest Path', 
        f'{t_pg_l6:.2f} ms' if t_pg_l6 != float('inf') else 'TIMEOUT (> 3 min)', 
        f'{t_neo_l6:.2f} ms', 
        f'{t_pg_l6/t_neo_l6:.2f}x' if t_pg_l6 != float('inf') else 'WINNER: Neo4j'
    ],
    [
        'Level 7: Unbounded Global Recursive', 
        f'{t_pg_l7:.2f} ms' if t_pg_l7 != float('inf') else 'TIMEOUT (> 3 min)', 
        f'{t_neo_l7:.2f} ms', 
        f'{t_pg_l7/t_neo_l7:.2f}x' if t_pg_l7 != float('inf') else 'WINNER: Neo4j'
    ]
]

headers = ['Workload Complexity Tier', 'PostgreSQL (Avg Time)', 'Neo4j (Avg Time)', 'Speedup Factor']
print(tabulate(table_data, headers=headers, tablefmt='grid'))

print('=============================================================')
print('===       EXPERIMENTAL PERFORMANCE WORKLOAD EVALUATED     ===')
print('=============================================================')