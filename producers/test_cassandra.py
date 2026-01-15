from cassandra.cluster import Cluster

cluster = Cluster(['localhost'])
session = cluster.connect('analytics')

rows = session.execute("SELECT * FROM user_events")
for row in rows:
    print(f"User {row.user_id} : {row.event_type} - {row.price}")

cluster.shutdown()