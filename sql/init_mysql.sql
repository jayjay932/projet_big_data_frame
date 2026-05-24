CREATE TABLE IF NOT EXISTS dm_frequentation_gare (
    code_gare           VARCHAR(20),
    nom_gare            VARCHAR(100),
    ligne               VARCHAR(10),
    annee               INT,
    mois                INT,
    total_validations   BIGINT,
    pic_validations     INT,
    tendance            VARCHAR(10),
    loaded_at           TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (code_gare, ligne, annee, mois)
);

CREATE TABLE IF NOT EXISTS dm_performance_reseau (
    service             VARCHAR(20),
    ligne               VARCHAR(10),
    annee               INT,
    mois                INT,
    avg_ponctualite     FLOAT,
    nb_jours_retard     INT,
    loaded_at           TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (service, ligne, annee, mois)
);