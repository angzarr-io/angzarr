-- No state kept for a reactor: its table, with the triggers that stamp its
-- rows, and any row still in it. What a reactor has to remember it reports as a
-- fact. The store's stamp stays as those rows left it.
DROP TABLE reactor_states;
