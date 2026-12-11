CREATE OR REPLACE TABLE `projekt-inwestycyjny.Dane_instrumentow.Instrument_types`
(
  Instrument_type_id INT64  OPTIONS(description="ID typu instrumentu finansowego - indeks"),
  Instrument_type    STRING OPTIONS(description="Nazwa typu instrumentu finansowego"),
  Instrument_type_main STRING OPTIONS(description="Główna kategoria instrumentu finansowego")
);
