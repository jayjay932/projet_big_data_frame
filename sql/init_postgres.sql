CREATE TABLE IF NOT EXISTS dm_prediction_retard (
    ligne               VARCHAR(10),
    date_mesure         DATE,
    temperature_max     FLOAT,
    precipitation       FLOAT,
    taux_ponctualite    FLOAT,
    risque_retard       VARCHAR(10),
    loaded_at           TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (ligne, date_mesure)
);