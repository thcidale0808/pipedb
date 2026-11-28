# Implement the concrete details for the insert operation from a file and insert from a statement.
# This will be evolved to handle more types of inserts.
# It should basically do the following actions for the insert:
# * save the data into the disk in a compressed format
# * save the log of the records being inserted into the system log table.
# * save metadata of the records being inserted.
# * the tables information such as disk path and keys should be found in the system main table.
