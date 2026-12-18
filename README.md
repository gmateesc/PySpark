
## Problem statement



An e-commercw application stores information about the cars it sells as shown in the file inputs/Target_Data.xlsx.
A supplier stores information about its cars in the format shown in inputs/supplier_car.json 

The goal is to write a Spark Pipeline that transforms the supplier data so that it can be directly loaded into the target dataset without any changes. 


The pipeline must include the following steps: 

- Pre-processing:
  load the supplier data into a dataset and transform the supplier data to achieve the same granularity as the target data. (Hint: how many rows per product do you have in the target data?) Be aware of character encodings when processing the data. 

- Normalisation: 
convert the pre-processed data to normalized data so that the attribute value 
in the supplier to matches that of the target by harmonizing spelling, 
language, units used, normalising “Yes” to 1 and “No” to 0.

- Extraction: the following car features must be extracted from supplier attributes 
  - The value of the supplier attribute “ConsumptionTotalText” into the attribute 
   “extracted-value-ConsumptionTotalText”.
  - The unit of the consumption from the supplier attribute “ConsumptionTotalText” into a
    the attribute “extracted-unit-ConsumptionTotalText” 

- Integration: transform the extracted supplier data into a new dataset with target data schema as follows
  - keep the attributes mapped to the target schema 
  - discard the attributes not mapped to the target schema 
  - keep the number of records from the supplier data 


## Description of the code

The code consists of two Python scripts

  - src/01_analysis.py  - preliminary analysis

  - src/02_ETL.py - applies ETL to transform supplier_car.json along the lines to Target_Data.xlsx
                    and stored the resulting CSV file under outputs/


To run the code

- run analysis src/01_analysis.py with

    01_analysis.sh

  Example run is in 01_analysis.log


- run ETL code src/02_ETL.py with

    02_ETL.sh

  Example run log is in 02_ETL.log

  The resulting CSV file under outputs and I put a copy under ETL_result





