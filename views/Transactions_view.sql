CREATE OR REPLACE VIEW `projekt-inwestycyjny.Transactions.Transactions_view` AS
WITH
-- Przechowuje dane transakcji giełdowych
transactions_data_raw AS (
  SELECT * FROM `projekt-inwestycyjny.Transactions.Transactions`
),
-- Przechowuje informacje o kursach walut na dany dzień
currency_data_raw AS (
  SELECT * FROM `projekt-inwestycyjny.Waluty.Currency_view`
),
-- Przechowuje dane instrumentów finansowych
instruments_data AS (
  SELECT * FROM `projekt-inwestycyjny.Dane_instrumentow.Instruments`
),
-- Przechowuje dane typów instrumentów finansowych
instruments_types AS (
  SELECT * FROM `projekt-inwestycyjny.Dane_instrumentow.Instrument_types`
),
-- Przechowuje dane giełdowe instrumentów finansowych
daily_raw AS (
  SELECT * FROM `projekt-inwestycyjny.Dane_instrumentow.Daily`
),

-- TRANSACTIONS DATA --
transactions_data AS (
  SELECT *
  FROM transactions_data_raw
  QUALIFY TRUE
    AND ROW_NUMBER() OVER (
      PARTITION BY Project_id, Transaction_id, Transaction_type
    ) = 1
),

-- CURRENCY_DATA --
/* Przechowuje informacje o kursach walutowych, wraz z wyznaczeniem kursu walutowego na dzień poprzedni */
currency_data AS (
  SELECT
    * EXCEPT (Currency_date),
    CAST(Currency_date AS DATE) AS Currency_date
  FROM currency_data_raw
  WHERE TRUE
),

-- DAILY --
/* Przechowuje dane z dziennego scrapingu*/
daily AS (
  SELECT *
  FROM daily_raw
  QUALIFY TRUE
    AND ROW_NUMBER() OVER unique_entries = 1
  WINDOW unique_entries AS (
    PARTITION BY Project_id, Ticker, `Date`
    -- Przy kilku wpisach z tego samego dnia wybierz wiersz z ceną zamknięcia.
    ORDER BY (Close IS NOT NULL) DESC
  )
),

-- DATA AGGREGATED --
/*
Połączenie wszystkich danych.
Wyznaczenie wskaźników:
- Kwartału,
- Wartość transakcji w PLN,
- Grupy transakcyjnej,
- Wolumenu transakcji wraz ze znakiem,
- Liczby dni, która upłynęła od danej transakcji.
*/
data_aggregated AS (
  SELECT
    transactions_data.* EXCEPT (Project_id, Instrument_id, Currency),
    instruments_data.* EXCEPT (Project_id, Instrument_id, Instrument_type_id, Ticker),
    instruments_types.* EXCEPT (Instrument_type_id),
    IF(daily_project.Project_id IS NOT NULL, daily_project, daily_shared).*
      EXCEPT (Project_id, Ticker, `Date`),
    currency_data.* EXCEPT (Currency, Currency_date, last_currency_close, Currency_close),
    transactions_data.Project_id AS Project_id,
    instruments_data.Instrument_id AS Instrument_id,
    instruments_data.Ticker AS Ticker,
    transactions_data.Currency AS Currency,
    instruments_types.Instrument_type_id AS Instrument_type_id,
    COALESCE(currency_data.Currency_date, CAST(transactions_data.Transaction_timestamp AS DATE)) AS Currency_date,
    IF(transactions_data.Currency = 'PLN', 1, currency_data.Currency_close) AS Currency_close,
    IF(transactions_data.Currency = 'PLN', 1, currency_data.last_currency_close) AS last_currency_close,
    -- Utworzenie kolumny, która przechowuje wartość transakcji w PLN
    ROUND(
      Transaction_amount * Transaction_price *
      IF(transactions_data.Currency = 'PLN', 1, currency_data.last_currency_close),
      2
    ) AS Transaction_value_pln,
    -- Utworzenie grupy instrumentów, dla rozliczeń podatkowych
    CASE
      WHEN Transaction_type = 'Sell'      THEN 'Sell_amount'
      WHEN Transaction_type = 'Wykup'     THEN 'Sell_amount'
      WHEN Transaction_type = 'Buy'       THEN 'Buy_amount'
      WHEN Transaction_type = 'Dywidenda' THEN 'Div_related_amount'
      WHEN Transaction_type = 'Odsetki'   THEN 'Div_related_amount'
      ELSE NULL
    END AS Transaction_type_group,
    CASE
      WHEN Transaction_type = 'Sell'      THEN SAFE_NEGATE(Transaction_amount)
      WHEN Transaction_type = 'Wykup'     THEN SAFE_NEGATE(Transaction_amount)
      WHEN Transaction_type = 'Buy'       THEN Transaction_amount
      WHEN Transaction_type = 'Dywidenda' THEN 0
      WHEN Transaction_type = 'Odsetki'   THEN 0
    END AS Transaction_amount_with_sign,
    -- Liczba dni, która upłynęła od transakcji do dnia dzisiejszego
    DATE_DIFF(CURRENT_DATE(), CAST(transactions_data.Transaction_timestamp AS DATE), DAY) AS age_of_instrument
  FROM transactions_data
  -- Połączenie z danymi instrumentów
  LEFT JOIN instruments_data
    ON transactions_data.Instrument_id = instruments_data.Instrument_id
    AND transactions_data.Project_id = instruments_data.Project_id
  -- Połączenie z danymi typów instrumentów
  LEFT JOIN instruments_types
    ON instruments_data.Instrument_type_id = instruments_types.Instrument_type_id
  -- Połączenie z danymi giełdowymi
  LEFT JOIN daily AS daily_project
    ON instruments_data.Ticker = daily_project.Ticker
    AND CAST(transactions_data.Transaction_timestamp AS DATE) = daily_project.`Date`
    AND transactions_data.Project_id = daily_project.Project_id
  LEFT JOIN daily AS daily_shared
    ON instruments_data.Ticker = daily_shared.Ticker
    AND CAST(transactions_data.Transaction_timestamp AS DATE) = daily_shared.`Date`
    AND daily_shared.Project_id IS NULL
  -- Połączanie z danymi walutowymi
  LEFT JOIN currency_data
    ON CAST(transactions_data.Transaction_timestamp AS DATE) = currency_data.Currency_date
    AND transactions_data.Currency = currency_data.Currency
),

-- PRE FINAL AGGREGATION --
/*
Oznaczenie kolumn:
- transaction_date_buy_ticker_amount - suma wolumenu zakupowego lub sprzedażowego na moment transakcj.
Wartość jest sumowana po typie transakcji (buy/sell).
- transaction_date_ticker_value - wartość giełdowa instrumentu finansowego na moment transakcji.
- transaction_date_ticker_amount - suma wolumenu uwzględniająca rodzaj transakcji.
Jest to aktualna ilość wolumenu danego instrumentu na moment transakcji
- cumulative_sell_amoutn_per_ticker - jest to łączna, niezależna od daty transakcji wartość wolumenu sprzedanego danego instrumentu
*/
data_aggregated_with_windows AS (
  SELECT
    *,
    -- Wyznacza wartość wolumenu danego instrumentu na moment danej transakcji (po danej transakcji)
    SUM(Transaction_amount_with_sign) OVER transaction_amount_until_transaction_date AS transaction_date_ticker_amount,
    -- Wyznacza wartość danego instrumentu na moment danej transakcji (po danej transakcji)
    ROUND(SUM(Transaction_amount_with_sign) OVER transaction_amount_until_transaction_date * Close, 2)
      AS transaction_date_ticker_value,
    -- Wyznacza wartość wolumenu danego instrumentu na moment danej transakcji (po danej transakcji), lecz z uwzglęnieniem typu transakcji
    SUM(Transaction_amount) OVER transaction_amount_with_type_until_transaction_date AS transaction_date_buy_ticker_amount,
    -- Wyznacza całkowitą wartość sprzedaży danego instrumentu finansowego
    CASE
      WHEN Transaction_type_group = 'Sell_amount' THEN SUM(Transaction_amount) OVER transaction_sell_amount_window
      ELSE NULL
    END AS cumulative_sell_amount_per_ticker
  FROM data_aggregated
  WINDOW
    transaction_amount_until_transaction_date AS (
      PARTITION BY Project_id, Ticker
      ORDER BY transaction_timestamp
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ),
    transaction_amount_with_type_until_transaction_date AS (
      PARTITION BY Project_id, Ticker, Transaction_type_group
      ORDER BY transaction_timestamp
      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ),
    transaction_sell_amount_window AS (
      PARTITION BY Project_id, Ticker, Transaction_type_group
      ORDER BY transaction_timestamp
      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    )
),

-- Wycena instrumentów danego typu w PLN na koniec dnia transakcji.
daily_instrument_changes AS (
  SELECT
    Project_id, Instrument_type_id, Instrument_id, Ticker,
    CAST(Transaction_timestamp AS DATE) AS balance_date,
    SUM(Transaction_amount_with_sign) AS amount_change
  FROM data_aggregated
  GROUP BY Project_id, Instrument_type_id, Instrument_id, Ticker, balance_date
),

-- Stan po wszystkich transakcjach dnia obowiązuje do kolejnej zmiany stanu.
instrument_balance_periods AS (
  SELECT
    Project_id, Instrument_type_id, Instrument_id, Ticker, balance_date,
    SUM(amount_change) OVER (
      instrument_history ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS closing_amount,
    LEAD(balance_date) OVER instrument_history AS next_balance_date
  FROM daily_instrument_changes
  WINDOW instrument_history AS (
    PARTITION BY Project_id, Instrument_type_id, Instrument_id, Ticker
    ORDER BY balance_date
  )
),

-- Dla każdego źródła cena obowiązuje aż do następnego dostępnego zamknięcia.
quote_periods AS (
  SELECT
    Project_id, Ticker, `Date` AS quote_date, Close,
    LEAD(`Date`) OVER (PARTITION BY Project_id, Ticker ORDER BY `Date`) AS next_quote_date
  FROM daily
  WHERE Close IS NOT NULL AND `Date` IS NOT NULL
),

type_valuation_dates AS (
  SELECT DISTINCT Project_id, Instrument_type_id, balance_date AS valuation_date
  FROM daily_instrument_changes
),

positions_for_valuation AS (
  SELECT
    v.Project_id, v.Instrument_type_id, v.valuation_date, b.closing_amount,
    -- Nowsza data ma pierwszeństwo. Przy tej samej dacie wybieramy notowanie projektu.
    CASE
      WHEN qp.quote_date IS NOT NULL
        AND (qs.quote_date IS NULL OR qp.quote_date >= qs.quote_date)
      THEN qp.Close
      ELSE qs.Close
    END AS close_pln
  FROM type_valuation_dates AS v
  LEFT JOIN instrument_balance_periods AS b
    ON b.Project_id = v.Project_id
    AND b.Instrument_type_id = v.Instrument_type_id
    AND b.balance_date <= v.valuation_date
    AND (b.next_balance_date IS NULL OR v.valuation_date < b.next_balance_date)
    AND b.closing_amount <> 0
  LEFT JOIN quote_periods AS qp
    ON qp.Project_id = v.Project_id AND qp.Ticker = b.Ticker
    AND qp.quote_date <= v.valuation_date
    AND (qp.next_quote_date IS NULL OR v.valuation_date < qp.next_quote_date)
  LEFT JOIN quote_periods AS qs
    ON qs.Project_id IS NULL AND qs.Ticker = b.Ticker
    AND qs.quote_date <= v.valuation_date
    AND (qs.next_quote_date IS NULL OR v.valuation_date < qs.next_quote_date)
),

instrument_type_daily_values AS (
  SELECT
    Project_id, Instrument_type_id, valuation_date,
    CASE
      WHEN COUNTIF(closing_amount IS NOT NULL AND close_pln IS NULL) > 0 THEN NULL
      ELSE ROUND(COALESCE(SUM(closing_amount * close_pln), 0), 2)
    END AS instrument_type_cumulative_value
  FROM positions_for_valuation
  GROUP BY Project_id, Instrument_type_id, valuation_date
),

-- FINAL AGGREGATION --
/*
Oznaczenie kolumn:
- instrument_type_cumulative_value - wartość wszystkich instrumentów danego typu w PLN na koniec dnia transakcji,
- cumulative_sell_amount_per_ticker - wartość sprzedaży danego instrumentu skumulowana TOTAL
*/
final_aggregation AS (
  SELECT
    t.* EXCEPT (cumulative_sell_amount_per_ticker),
    -- Określenie wartości danego typu instrumentu na danych dzień
    v.instrument_type_cumulative_value,
    -- Przepisanie wartości sprzedaży danego instrumentu na wiersze zakupowe & dywidendowe itp.
    COALESCE(MAX(t.cumulative_sell_amount_per_ticker) OVER instrument_window, 0) AS cumulative_sell_amount_per_ticker
  FROM data_aggregated_with_windows AS t
  LEFT JOIN instrument_type_daily_values AS v
    ON v.Project_id = t.Project_id
    AND v.Instrument_type_id = t.Instrument_type_id
    AND v.valuation_date = CAST(t.Transaction_timestamp AS DATE)
  WINDOW instrument_window AS (PARTITION BY t.Project_id, t.Ticker)
)

SELECT
  Transaction_id,
  CAST(Transaction_timestamp AS DATE) AS Transaction_date,
  Transaction_timestamp,
  * EXCEPT (Transaction_id, Transaction_timestamp)
FROM final_aggregation
ORDER BY Project_id, Transaction_timestamp;
