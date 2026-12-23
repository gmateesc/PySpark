# Proof of concept

## Description of the code

The code consists of two Python scripts

  - src/01_analysis.py  - preliminary analysis

  - src/02_ETL.py - applies ETL to transform supplier_car.json along the lines to Target_Data.xlsx and stored the resulting CSV file under outputs/


## Running the code

- run analysis src/01_analysis.py with

    01_analysis.sh

   Running 01_analysis.ch creates the log file 01_analysis.log


- run ETL code src/02_ETL.py with

    02_ETL.sh

  Running 02_ETL.sh creates the log file 02_ETL.log



## End result

The resulting CSV file is under outputs and a copy is under ETL_result



