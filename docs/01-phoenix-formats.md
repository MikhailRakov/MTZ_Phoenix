# Phoenix MTU-5 — форматы файлов и обработка (выжимка из руководства)

Источник: CD `/run/media/temp/RAKOVMS/mtu-5` (Phoenix Geophysics). Текстовые выжимки
PDF после `pdftotext -layout` лежат в `/tmp/mtu5_txt/`:
`Data_Processing_User_Guide_v.3-online.txt` (5580 стр.), `TStoFT30.txt` (839),
`EDISTD.txt` (6255, EDI-стандарт), `MTU_User_Guide_V2.0.txt` (4942),
`DataProcessFlow.txt`, `Calibration Concepts and Utilities.txt`, `SysCal_V6 Manual.txt`,
`TStoASCv2.txt`, `MTPLOT.txt`, `MTU_Noise_Tests.txt`, `ModulesAndPhase.txt`,
`V5 System 2000 Calibration Files.txt`, `Data Types.txt`, `CF_Card_Handling.txt`,
`LED Indications (excerpt).txt`.
Образцы данных: `MTZ_S/MT_data_C_flash/` (239 .CLC, 56 .CLB, 10 .tbl, 4 .TS3/.TS4/.TS5),
CD `SAMPLE/MTU-DATA/MTU-Tser/WHT-data/` (1269C06A.{TSH,TSL,TBL,HDR,TXH,TXL} + `.txt` дамп TBL),
`SAMPLE/MTU-DATA/MTU-EDI/` (EDI-образцы), `SAMPLE/MT-DOCS/MT-FMT.TXT`.

## 1. Конвейер обработки (Data_Processing_User_Guide, гл. 1–2)

```
временные ряды (.TSn) + .TBL + калибровки (.CLB/.CLC)
        │  TStoFT (SSMT2000 → Fourier Transform)
        ▼
фурье-коэффициенты .FCn  (по окнам × частотам × каналам)
        │  robust reprocessing (SSMT2000)
        ▼
кросс-спектры .?MT / .MT?  (импеданс, кажущееся ρ, фаза)
        │  MT-Editor
        ▼
EDI  (.EDI)  ──►  профильный формат AP3DMT Profiles.dat
```

Ключевые параметры обработки (гл. 2):
- **Входные данные**: measured field / white noise / parallel noise; hourly files.
- **Выход**: 2 или 4 частоты на октаву; **Bands/Levels** 3..7; нормальная/одна полоса/расширенные полосы.
  Расширенные (Band 7) требуют ≥ 18 ч непрерывной записи (MTU-A+AMTC-30: 10–0.5 Гц Band 5;
  MTU-A+ MTC-50 и MTU+MTC-50: 1000–10000 с Band 7).
- **Robust-параметры**: тип coherency 1..8 (1=2+3, 2=M(Ex,H), 3=M(Ey,H), 4=5+6, 5=P(Ex,H),
  6=P(Ey,H), 7=M(Hx,R)·M(Hy,R), 8=P(Hx,R)·P(Hy,R)); порог перехода к следующей частоте 0.80–0.95
  (0.95 шумно → 0.80 чисто); макс. доля отбраковки 0.25–0.75; тип веса Rho variance (по умолч.) /
  Ordinary coherency / No weight; weight cutoff 0.01–0.99; макс. crosspowers 1..100
  (число сегментов, на которые делится ряд по частоте); поворот азимута.
- **Калибровки**: .CLB — прибор (серийник мту), .CLC — датчик (COILssss.CLC — MTC-50,
  AMTCssss.CLC — MTC-30, LOOPssss.CLC — al-100). DEFAULT.TBL убирает comb-фильтр частоты сети.

## 2. Временные ряды .TSn (Appendix D руководства)

- Файл = последовательность **записей**; запись = **тег** (16 байт в .TSH/.TSL, 32 байта в .TSn) + данные.
- Скан = один отсчёт каждого канала в один момент времени; **сканы хранятся последовательно по каналам**
  (канал 1, канал 2, … — нумерация с 1); сканы идут в порядке времени. Внутри записи сканы
  выровнены по UTC-секунде (первый скан записи ровно на целой секунде); запись охватывает 1 с
  (Bands 3,4,5) или 0.1 с (Band 2). Частота дискретизации — целое кратное 1 Гц.
- **Отсчёты 24-бит two's complement, 3 байта, LSB first** (порядок байт little-endian внутри отсчёта).
- Расширение ↔ частота дискретизации: `.TSH` = Band 3&4 (V5-совместимый), `.TSL` = Band 5,
  `.TS2` = 24000 Гц, `.TS3` = 2400 Гц, `.TS4` = 150 Гц, `.TS5` = 15 Гц.
- **Карта тега** (байты):
  - 0–7 — UTC первого скана: 0 сек, 1 мин, 2 час, 3 день, 4 месяц, 5 год (2 цифры), 6 день недели, 7 век;
  - 8–9 — серийный номер прибора (16 бит);
  - 10–11 — число сканов в записи (16 бит; для TS2 запись = 1 с, т.е. равно fs);
  - 12 — число каналов в скане; 13 — длина тега (TSn: 32) либо код длины тега (TSH/TSL: 0 ⇒ 16 байт);
  - 14 — статус (код); 15 — битовые флаги насыщения (бит 0 = канал 1 …);
  - 16 — резерв; 17 — длина отсчёта в байтах (сейчас 3);
  - 18–19 — частота дискретизации в единицах из байта 20; 20 — единицы: 0=сек(Гц),1=мин,2=час,3=день;
  - 21 — статус часов (4 = GPS locked, 3 = кристалл инициализирован GPS);
  - 22–25 — ошибка часов, µs (int32, + поздно / − рано); 26–31 — резерв (0).
- Коды статуса (байт 14): 0 normal, 1 internal error, 2 reserved, 3 saturation of front-end analog,
  4 DSP internal error, 5 internal error, 6 processor timeout without DSP data, 7/8 internal error.
- Имя файла: `ssssmdda` (серийник, месяц в HEX, дeнь, буква α при повторной записи). Папка `yyyy-Hdd`.
- **Декодирование в JS** (эталон для порта в Go): `phoenixImpedance.js → parseLegacyTsn`
  (32-байтный тег, nscan LE u16 @10, nch @12, fs u16 @18; 24-бит LE; деинтерлив 5 каналов
  `['ex','ey','hx','hy','hz']`).

## 3. .TBL — параметры станции/записи

25-байтовые записи: `[0..3]` TAG (4 ASCII, 2–4 символа), `[4..10]` служебный заголовок,
`[11]` тип значения (0x00 u32 LE, 0x01 f64 LE, 0x02 строка 4 симв. / i32, 0x04 строка ≤13 байт,
0x05 дата/время 8 байт), `[12..24]` значение; конец файла — маркер `0x03 00 00 00 …`.
Дата/время: `[flag, sec, min, hour, month, year(2), day, century(0x14=20xx)]`.
Типичные теги: `INIT, RQST, MODE, AQST, SNUM, VER, HW, SITE, CMPY, SRVY, ATYP, NREF, FILE, NUTC,
STIM, ETIM, HTIM, ETMH, HSMP, SGIN, EGN, HGN, ACDC, ACDH, LPFR, LFRQ, V5SR, L3NS, L4NS,
SRL3/SRL4/SRL5 (3072/384/24), CHEX..CHHZ (номера каналов), EXAC/EXDC/…/HZDC (коэффициенты
усиления), EXR/EYR/EAZM/EXLN/EYLN/HAZM, HXSN/HYSN/HZSN (датчики), TOTL, BADR, SATR, NSAT,
LFIX, CLST, OCTR, TERR, ELEV, LATG/LNGG (DMS-позиции, формат `4348.551,N`), XDOS, CALS, CCLS`.
Реализация: `MTZ_S/front/js/import/phoenix/phoenixParser.js` (`parseTbl`, `extractStationInfo`,
`parseDmsCoordinate`) — портировать в Go `internal/phoenix` (совместимость по тегам).

## 4. Калибровки .CLB / .CLC / .CLE

Заголовок 132 байта: +20 модель (`MTU52`/`MTU5A`), +32 прошивка, +64 серийный номер датчика (13 байт).
Далее строки по 32 или 128 байт: +0 тип секции, +4 uint32 LE период (мкс, f = 1e6/period),
+8 6×float32 (строка 32 Б) или 30×float32 (128 Б, 5 групп по 6). В группе: [0],[1] отклик
(Re/Im или amp/phase), [2] погрешность, [3] константа файла (усиление/нормировка), [4],[5] amp и phase.
Парсеры: `phoenixParser.js → parseCalFile`, `calResponseCurves`, `calResponseCurvesByType`, `matchCalFiles`.

## 5. .FCn — фурье-коэффициенты (TSToFT30.txt, §5)

Заголовок `DftTagFT` (≥128 байт) + записи `DftFT` (10 байт каждая: 1 байт quality flag,
4 float32 Re, 4 float32 Im; в документе «5-9» — смещение 5, т.е. всего 10 байт).
DftTagFT:
- 0–7 UTC центра окна (sec,min,hour,day,month,year,weekday,century); 8–9 serial; 10–11 число DFT;
  12 число каналов; 13–14 длина тега; 15 = 10 (размер DftFT); 16 = 16 (признак FCn);
- 17 единицы/поворот (0 = V/√Hz без калибровки H; 1..4 = V/m/√Hz и T/√Hz, unrotated/true north/
  magnetic north/survey grid north); 18–33 флаги каналов (биты 0–3: 00 Ex, 01 Ey, 02 Hx, 03 Hy, 04 Hz);
- 34–37 индекс окна (u32, чётный); 38–45 lat f64; 46–53 lon f64; 54–69 спец. массивы;
  70–71 число окон; 72–75 секунд данных в записи; 76–83 UTC опорного времени (обычно 2000-01-01);
  84–91 интервал между центрами окон (f64, с); 92–99 длина окна (f64, с); 100–101 число частот
  в верхней октаве (2 для V-5); 102–103 частот в каждой нижней октаве; 104–105 всего частот;
  106–109 резерв; 110–237 частоты f32 по убыванию.
Частоты: отстающие октавы — частоты делятся на 2, окно удваивается; центр окна
`t = 2^n·Δt·(k + i + ½) + t_r`.
Примечание: в текущем проекте путь **TS→FCn→robust** заменён прямым DSP-конвейером
(см. `02-impedance-dsp.md`): спектры — Welch-оценки по ханн-окнам времени, импеданс —
из кросс-спектров E/H.

## 6. EDI (EDISTD.txt)

Полный стандарт EDI (6255 строк) в `/tmp/mtu5_txt/EDISTD.txt`; секции: `>HEAD`, `>INFO`,
`>DEFINEMEAS`, `>MTSECT`, `>ZROT`, `>ZXX …` и т.п. При необходимости экспорта — брать оттуда.
Готовые образцы: `SAMPLE/MTU-DATA/MTU-EDI/*.EDI`.

## 7. Другие файлы

- `.HDR` — текстовый отчёт о записи (референс-поле, XPR weighting, cutoff, max coh, notch,
  система калибровок, станция, азимуты каналов) — см. образец `1269C06A.HDR`.
- `.PFT` — параметры Fourier-преобразования (WindowScheme, FreqPerOctave, Bandwidth/NOctave
  per level, RecInterval, Overlap 1:50%, 2:25%, 4:12.5%; строки `keyword value comments`).
- `.PRM` — параметры robust-обработки.
- `.NPI` — параллельные шумовые тесты (`SAMPLE/PAR-NOI/`).
- `.TXH/.TXL` — тестовые/калибровочные сигналы («TAG-TSer»).
- Имена файлов калибровок: `ssss.CLB` (прибор), `COILssss.CLC` (MTC-50), `AMTCssss.CLC` (MTC-30),
  `LOOPssss.CLC` (airloop). Папка `Cal/`, данные — `Data/`.
