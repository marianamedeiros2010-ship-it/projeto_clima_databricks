-- Execute uma vez com identidade que tenha CREATE CATALOG no metastore.
-- Ajuste o nome se o catálogo próprio desejado tiver outro identificador.
CREATE CATALOG IF NOT EXISTS clima_urbano
COMMENT 'Catálogo próprio do projeto Clima urbano no Databricks';

CREATE SCHEMA IF NOT EXISTS clima_urbano.bronze;
CREATE SCHEMA IF NOT EXISTS clima_urbano.silver;
CREATE SCHEMA IF NOT EXISTS clima_urbano.gold;
CREATE VOLUME IF NOT EXISTS clima_urbano.bronze.landing;
