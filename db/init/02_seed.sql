-- =====================================================================
-- Project 13 — reference data (dimensions that do not come from a feed)
-- Values come from the Phase 0 probes unless marked otherwise.
-- =====================================================================

-- Calendar 2010-2030 (Hijri columns are filled later by Python)
INSERT INTO silver.dim_date (date_key, year, month, day, iso_weekday, is_weekend_ksa)
SELECT d::date,
       EXTRACT(YEAR    FROM d)::smallint,
       EXTRACT(MONTH   FROM d)::smallint,
       EXTRACT(DAY     FROM d)::smallint,
       EXTRACT(ISODOW  FROM d)::smallint,
       EXTRACT(ISODOW  FROM d) IN (5, 6)            -- Friday, Saturday
-- timestamp WITHOUT time zone on purpose: with a DST time zone (e.g. Africa/Cairo)
-- a date-based series can skip a midnight and silently drop the last day.
FROM generate_series('2010-01-01'::timestamp, '2030-12-31'::timestamp, interval '1 day') AS d;

INSERT INTO silver.dim_city (city_id, name_en, name_ar, latitude, longitude) VALUES
    (1, 'Makkah',  'مكة المكرمة',     21.42250, 39.82620),
    (2, 'Madinah', 'المدينة المنورة', 24.46720, 39.60240),
    (3, 'Jeddah',  'جدة',            21.54330, 39.17280),
    (4, 'Taif',    'الطائف',          21.27030, 40.41580);

INSERT INTO silver.dim_airport (airport_code, name_en, city_id, latitude, longitude) VALUES
    ('JED', 'King Abdulaziz International Airport',               3, 21.67960, 39.15650),
    ('MED', 'Prince Mohammad Bin Abdulaziz International Airport', 2, 24.55340, 39.70510),
    ('TIF', 'Taif International Airport',                          4, 21.48340, 40.54430);

-- Route ids and headsigns observed in the ETA / trip-plan responses.
-- assumed_vehicle_capacity = 85: Saudipedia (Makkah Bus Project) states the fleet is
-- 240 regular buses x 85 passengers and 160 articulated buses x 125 passengers.
-- The type used on 7A/7B is not published, so 85 is the conservative value;
-- 125 is the upper bound used in the sensitivity check.
INSERT INTO silver.dim_route (route_id, short_name, headsign, route_color, assumed_vehicle_capacity) VALUES
    ('Makkah Bus:7A_4149_2_3', '7A', 'قطار الحرمين - الشبيكة',      'DEC270', 85),
    ('Makkah Bus:7B_4921_2_3', '7B', 'قطار الحرمين - أبراج الساعة', NULL,     85);

-- Stops observed in the search / trip-plan responses
INSERT INTO silver.dim_stop (stop_id, stop_code, name_ar, latitude, longitude, city_id) VALUES
    ('Makkah Bus:7-77',  '7-77',  'محطة قطار الحرمين',    21.41644, 39.78935, 1),
    ('Makkah Bus:11-52', '11-52', 'محطة قطار الحرمين 80', 21.41675, 39.79100, 1),
    ('Makkah Bus:7-23',  '7-23',  'محطة قطار الحرمين 79', 21.41327, 39.78326, 1),
    ('Makkah Bus:7-25',  '7-25',  'الشبيكة 439',          21.42223, 39.82143, 1),
    ('Makkah Bus:7-24',  '7-24',  'جبل عمر 8',            21.42208, 39.82106, 1);

-- Articles: requested title -> canonical title found by the redirect resolver
INSERT INTO silver.dim_wiki_article (project, language, topic, requested_title, canonical_title) VALUES
    ('en.wikipedia', 'en', 'Makkah',           'Mecca',                       'Mecca'),
    ('en.wikipedia', 'en', 'Masjid al-Haram',  'Great_Mosque_of_Mecca',       'Masjid_al-Haram'),
    ('en.wikipedia', 'en', 'Haramain Railway', 'Haramain_high-speed_railway', 'Haramain_High_Speed_Railway'),
    ('ar.wikipedia', 'ar', 'Makkah',           'مكة_المكرمة',                  'مكة'),
    ('ar.wikipedia', 'ar', 'Masjid al-Haram',  'المسجد_الحرام',                'المسجد_الحرام'),
    ('ar.wikipedia', 'ar', 'Haramain Railway', 'قطار_الحرمين_السريع',          'قطار_الحرمين_السريع'),
    ('fr.wikipedia', 'fr', 'Makkah',           'La_Mecque',                   'La_Mecque'),
    ('fr.wikipedia', 'fr', 'Masjid al-Haram',  'Masjid_al-Haram',             'Mosquée_al-Haram');
