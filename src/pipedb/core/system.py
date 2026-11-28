# This module holds the system tables logic. It should create the system tables: main and log
# which will contain the following information:
# main: table name, keys, columns, disk path.
# log: tables name, operation (insert, etc), pointer to the records, status)
# These tables must be created once the application starts, and persisted on disk.
