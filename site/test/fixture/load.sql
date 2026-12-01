COPY bills_history FROM 'bills_history.csv' (FORMAT 'csv', quote '"', delimiter ',', header 1);
COPY billVersions_history FROM 'billversions_history.csv' (FORMAT 'csv', quote '"', delimiter ',', header 1);
COPY build FROM 'build.csv' (FORMAT 'csv', quote '"', delimiter ',', header 1);
COPY choices_history FROM 'choices_history.csv' (FORMAT 'csv', quote '"', delimiter ',', header 1);
COPY fetches FROM 'fetches.csv' (FORMAT 'csv', quote '"', delimiter ',', header 1);
COPY members_history FROM 'members_history.csv' (FORMAT 'csv', quote '"', delimiter ',', header 1);
COPY people_history FROM 'people_history.csv' (FORMAT 'csv', quote '"', delimiter ',', header 1);
COPY votes_history FROM 'votes_history.csv' (FORMAT 'csv', quote '"', delimiter ',', header 1);
