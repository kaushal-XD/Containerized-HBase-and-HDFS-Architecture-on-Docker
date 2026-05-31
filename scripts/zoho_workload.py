import happybase

print("Connecting to HBase...")
# Connect to the Thrift server we just exposed on port 9090
connection = happybase.Connection('localhost', port=9090)

table_name = 'zoho_eval_table'

# Clean up the table if you run this script multiple times
if table_name.encode() in connection.tables():
    print(f"Dropping existing table '{table_name}'...")
    connection.delete_table(table_name, disable=True)

print(f"Creating table '{table_name}'...")
# 'cf' is our Column Family
connection.create_table(table_name, {'cf': dict()})

table = connection.table(table_name)

print("Inserting 100 rows...")
# A simple loop to generate and insert 100 rows of data
for i in range(1, 101):
    row_key = f'row-{i}'.encode()
    # Storing data inside the 'cf' column family
    data = {b'cf:status': f'Zoho Evaluation Workload {i} Successful'.encode()}
    table.put(row_key, data)

print("Data inserted! Reading back the first 5 rows to verify:")
print("-" * 40)
for i in range(1, 6):
    row_key = f'row-{i}'.encode()
    row = table.row(row_key)
    print(f"Row Key: {row_key.decode()} | Data: {row[b'cf:status'].decode()}")
print("-" * 40)

connection.close()
print("Day 2 Python Client Verification Complete!")