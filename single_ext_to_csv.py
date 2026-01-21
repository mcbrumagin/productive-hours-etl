# simple helper script to extract a single extension's data from the csv
# useful for manual data analysis or testing

import sys
import csv
from datetime import datetime

input_filename = 'shyftoff_events.csv'
filter_column_name = 'Extension'

def get_date_key(row_dict):
    # The format code '%d-%b-%y' must match your CSV file's date format
    # TODO cleaner fallback system?
    try:
        return datetime.strptime(row_dict['Done On'], '%Y-%m-%dT%H:%M:%S.%f')
    except ValueError:
        try:
            return datetime.strptime(row_dict['Done On'], "%Y-%m-%dT%H:%M:%S")
        except ValueError:
            return datetime.strptime(row_dict['Done On'], "%Y-%m-%dT%H:%M")

def read_single_ext_to_csv(extension):
    output_filename = f'shyftoff_events_{extension}.csv'

    with open(input_filename, 'r', newline='', encoding='utf-8') as infile, \
        open(output_filename, 'w', newline='', encoding='utf-8') as outfile:
        
        reader = csv.DictReader(infile)
        data = list(reader)
        
        fieldnames = reader.fieldnames
        writer = csv.DictWriter(outfile, fieldnames=fieldnames)
        
        writer.writeheader()
        
        for row in sorted(data, key=get_date_key):
            if extension == 'all':
                writer.writerow(row)
            # Apply the filter condition
            elif row[filter_column_name] == extension:
                writer.writerow(row)

try:
    if len(sys.argv) != 2:
        print("Usage: python script.py <extension>")
        sys.exit(1)

    extension = sys.argv[1]

    print(f"Writing csv file for extension: {extension}")
    read_single_ext_to_csv(extension)
except Exception as e:
    print(f"Error: {e}")
