# DSP-конвейер «временные ряды → тензор импеданса → Profiles.dat»

Эталон реализации — **JS-модуль `MTZ_S/front/js/import/phoenix/phoenixImpedance.js`** (1020 стр.,
тесты `MTZ_S/tests/js/phoenixImpedance.test.js`, ~27 тестов). По заданию Go-модуля обработки
импеданса в MTZ_S нет — при переносе в `MTZ_Phoenix` его нужно **портировать 1:1** (не дублировать
логику двух версий навсегда: порт в Go — источник истины для бэкенда, браузерная версия остаётся
только для предпросмотра и обратной совместимости).

## 1. Входные форматы («приведённые к гладкому виду» временные ряды)

Поддерживаются три формата бинарных временных рядов (функции `parser` в том же файле):

| Функция | Формат | Что возвращает |
|---|---|---|
| `parseNativeBin(buf)` | новое поколение (DAA09): 128-байтный заголовок + кадры (frameSize по умолч. 64: `(frameSize-4)/3` отсчётов по 3 байта big-endian + 4-байтный футер `frameIndex&0x0fffffff | saturations<<28`) | `{header{fileType,fileVersion,headerSize,instType,instSerial,recId,chId,fileSequence,fragPeriod,chHwv,chSer,chFir,confFp[8],sampleRateBase,sampleRateExp,sampleRate,frameSize,gpsLong,gpsLat,altitude,adPlusMinusRange}, samples:Float64Array, frameSize, saturations, missingFrames, nFrames}` |
| `parseDecimatedBin(buf, {segmented})` | децимарованные `.td_24k` (segmented: 32-байтные заголовки записей после 128-байтного заголовка) и `.td_150` (segmented=false: поток float32) | `{header, samples, records[{timestamp, samplesInRecord, satCount, missCount, min, max, flag, values}]}` |
| `parseLegacyTsn(buf)` | legacy `.TSN` (32-байтный тег, nscan LE u16 @10, nch @12, fs u16 @18; 24-битные LE-отсчёты, деинтерлив 5 каналов) | `{blocks[{fs, nch, nscan, boxnum, datetime{sec,min,hour,day,month,year,weekday,century}, channelOrder, channels{ex,ey,hx,hy,hz}}]}` |

Масштабирование в физические единицы:
- новое поколение: `nativeGains(header)` → `{channelType('E'|'H'), board, mainGain, preampGain,
  attenuatorGain, intrinsicGain, totalGain}` (`BCM03:{main:16,preamp:4}`, `BCM06:{main:6,preamp:1}`,
  `BCM05:{main:8,preamp:2}`; `ATTENUATOR_RATIO=523/5223`; E если `confFp[1]&0x08`, иначе H;
  аттенюатор при `confFp[4]&0x01`; intrinsic 0.5 при `confFp[0]&0x01` для E);
  `nativeSampleToVolts(header) = range / gains.totalGain / 2^31` (range из `header.adPlusMinusRange`, по умолч. 5).
- legacy: `legacyChannelScale(tags, channel)` → `{unit, factor}|null`:
  E: `FSCV/2^23*1000/EGN/EXLN*1000` → [mV/km]; H: `FSCV/2^23*1000/HGN/HATT/HNOM` → [nT].
  (важно: для Ey `phoenixArchive.js` использует `EYLN`.)

## 2. DSP-ядро (чистые функции, без DOM и HTTP)

- `fft(re, im)` — in-place radix-2, ядро `exp(-i*2πkn/N)`, без нормировки.
- `hannWindow(n)` — **ПЕРИОДИЧЕСКОЕ** окно Ханна: `0.5*(1-cos(2πk/n))`, знаменатель `n`
  (только так ДПФ окна зануляет бины вне {0,±1}, зеркальная составляющая не протекает в S).
- `lowpassFir(x, cutoff, taps=31)` — **циркулярная** свёртка по модулю n (mirror-padding ×700 хуже
  в ВЧ-тесте!). `decimateSeries(x, factor, taps=31)` — ресемплинг с lowpass.
- `rotatePair(a, b, theta)` — поворот пары H при `rotation` (азимут).

### `estimateImpedanceSpectra({channels:{ex,ey,hx,hy}, fs, frequencies, windowSize, overlap=0.5, rotation=0})`

Алгоритм (окно Уэлча + кросс-спектральная оценка, аналог RoccO):
1. Проверки: все 4 канала заданы, `fs>0`, длины равны; `N = windowSize || наибольшая степень двойки
   ≤ max(8, floor(n/4))`; `N ≥ 4`; `n ≥ 2N`; `step = max(1, round(N*(1-clamp(overlap,0,0.95))))`;
   `nWin = floor((n-N)/step)+1`; `nWin ≥ 4`.
2. Для каждого окна: `buf[i] = data[start+i]*win[i]`, FFT по ex, ey, hxRot, hyRot.
3. Накопление матриц кросс-спектров на бинах: `ee`/`hh` — эрмитовы 2×2 (`[00,01,10,11]`),
   `eh` — E-строка × H-столбец (не эрмитова), индексация `b = bin*4` + смещение 0..3.
   Нормировка на число окон `inv = 1/nWin` в конце. DC и Найквист не используются.
4. Запрошенные частоты: `bin = round(f*N/fs)`, отбрасываются вне `[1, N/4)`;
   `freq = bin*fs/N`; сортировка по freq.
5. `dof = max(1, 4*nWin - 8)`; для каждого бина `solveAtBin`:
   - `Z = S_EH · S_HH^-1`; вырожденность если `!(detAbs > 1e-10 * max(|S00||S11|, 1e-300))`;
   - остаток `RSS = tr(S_EE) - 2·Re tr(Z·S_HE) + tr(Z^H·Z·S_HH)`; `sigma = sqrt(rss/dof)`;
   - ошибка `err = sigma * |inv| / sqrt(nWin)`;
   - частичная когерентность `partialCoherence` ограничена [0,1].
   Результат на частоту: `{freq, requestedFreq, period, nWindows, degenerate, zxx, zxy, zyx, zyy,
   coherence:{zxx,zxy,zyx,zyy}, error:{zxx,zxy,zyx,zyy}}`.
   ⚠️ Ошибка в `error` — абсолютная в тех же единицах, что и Z; при `degenerate` — см. `buildPhoenixProfilesDat`
   (fallback `max(amp*0.05, 1e-30)`).
6. `apparentResistivity(zre, zim, freq, {units:'ap3dmt'})` — ρ = μ0|Z|²/(2πf) для Z в [V/m]/[T],
   либо |Z|²/(2πfμ0) для Ом (units='ohm'); `impedancePhaseDeg`; `halfSpaceImpedance(rho, freq, {convention:'ap3dmt'})`.

## 3. Конвенции (критично, не путать!)

- **FFT** в `phoenixImpedance.js`: ядро `exp(-i2πkn/N)`, положительный бин содержит фазор в
  конвенции `exp(+iωt)`: `x[n]=Re{P·e^{+iωn}}` → `X[k]=(N/2)P`.
- **Оценка Z** (`estimateImpedanceSpectra`) — E/H в конвенции `exp(+iωt)`; для полупространства
  фаза Z = **+45°**, |Z| = sqrt(ωμ0ρ).
- **AP3DMT Profiles.dat** объявляет конвенцию `exp(-iωt)` → `Z_ap3dmt = conj(Z_raw)`; фаза
  полупространства = **−45°**. В JS это `impedanceToAp3dmt(z, {sign=1})` возвращает `-conj(Z)`
  (знак «−» компенсирует соглашение SimPEG о поле E; в `Ph.Profiles.dat` для AP3DMT нужен
  знак: см. тест `impedanceToAp3dmt = -conj(Z)`).
- **Единицы**: оценка Z для legacy Phoenix — в `(mV/km)/nT`; перевод в `[V/m]/[T]` (AP3DMT) —
  множитель `IMPEDANCE_TO_AP3DMT = 1e3` (1 mV/km = 1e-6 V/m; 1 nT = 1e-9 T). Для нового поколения
  — по `nativeGains` (V на единицу канала; физический перевод в V/m и T лежит через длины диполя
  и калибровку катушки — учитывать при конвертации, но не менять формулу оценки).
- **Кажущееся ρ**: `Z` в [V/m]/[T] → `ρ = μ0|Z|²/(2πf)`; `Z` в Ом → `ρ = |Z|²/(2πfμ0)`.

## 4. Ротация азимутов и «перевод модулей» (ModulesAndPhase.txt)

Файл на CD: «Перевод модулей и фаз импедансов от Канады к России» — при смене соглашения осей
модули переставляются: `|Zxx|р=|Zyy|К`, `|Zxy|р=|Zyx|К`, `|Zyx|р=|Zxy|К`, `|Zyy|р=|Zxx|К`;
фазы: `Arg Zxx_р = 180 − Arg Zyy_К`, `Arg Zxy_р = −180 − Arg Zyx_К`,
`Arg Zyx_р = 180 − Arg Zxy_К`, `Arg Zyy_р = 180 − Arg Zxx_К`.
⚠️ Это НЕ то же, что «antenna rotation» `rotation` в `estimateImpedanceSpectra` (поворот H-пары на
азимут): тот применяется к каналам до оценки. Оба пересчёта не путать.

## 5. Выход — Profiles.dat (AP3DMT)

Эталон: `MTZ_S/Profiles.dat` (240237 B). Формат фиксированной ширины:

```
#  Synthetic 3D MT data written in Matlab
#  Period(s) Code GG_Lat GG_Lon X(m) Y(m) Z(m) Component Real Imag Error
>  Full_Impedance
>  exp(-i\omega t)
>  [V/m]/[T]
>   0.000
>     0.0000000    0.0000000    0.000
>  12 29                       ← nPeriods nStations
1.000000E+01 006-034    0.0000000    0.0000000  -285888.676   -18205.476        0.000 ZXX   -3.089081E+02    3.656779E+01    1.948135E+02
...
```
- Строка данных (`formatRow` в JS): `exp6(period)` padStart(12) + ' ' + `code` padEnd(7) + ' ' +
  `lat.toFixed(7)` padStart(12) + ' ' + `lon.toFixed(7)` padStart(12) + ' ' + `X.toFixed(3)` padStart(12)
  + ' ' + `Y.toFixed(3)` padStart(12) + ' ' + `Z.toFixed(3)` padStart(12) + ' ' + component (ZXX..ZYY)
  + ' ' + `exp6(real)` padStart(15) + ' ' + `exp6(imag)` padStart(15) + ' ' + `exp6(err)` padStart(15).
- `exp6`: `toExponential(6)` → `1.000000E+01` (мантисса 6 знаков, показатель 2 цифры с `E±`).
- Порядок — внешний цикл по периодам (`k`), внутренний по станциям; внутри станции ZXX, ZXY, ZYX, ZYY.
- `buildPhoenixProfilesDat(stations, periods, opts)`:
  `opts.impedanceScale` (default 1), `opts.header` (default `'Phoenix MT data processed in browser'`),
  `st.error?.[k]?.[c] ?? errRow.zxx ?? 0`, fallback ошибки `max(amp*0.05, 1e-30)`.
- `stationFromChannels({channels, fs, frequencies, code, lat, lon, x, y, z, ...rest})` — сборка
  станции из временных рядов площадки → `{station, spectra}` (поля `zxx..zyy`, `coherence[]`, `error[]`).

## 6. Параметры из задания (очередь impedance_queue) ↔ DSP

Поля `params` сообщения очереди:

| Параметр | Смысл | Соответствие в DSP |
|---|---|---|
| `sampling_rate` | fs, Гц | `fs` в `estimateImpedanceSpectra` |
| `notch_freq` | частота сети (50/60), режекция | **явного notch-фильтра в JS-модуле нет**; closest — `lowpassFir(x, cutoff)`; для 50 Гц режекции при необходимости добавить узкополосный FIR/comb (не менять эталон API без теста); на входе данные уже «приведены к гладкому виду» — notch часто не нужен |
| `segment_length` | длина сегмента/окна | `windowSize` (N) — **должен быть степенью 2** для radix-2 FFT (иначе округлить/ошибка) |
| `robust_method` | `mahalanobis` и др. | в JS-оценке **нет** итеративного robust-перевзвешивания (однократная Welch-оценка); параметр принять/сохранить; реализация robust — отдельная опция, не ломать эталонные тесты |

Частоты: если не заданы — сетка логарифмическая (как `STANDARD_PERIODS` в `phoenixArchive.js`:
10⁻⁴…10⁴ с шаг 0.2 декады, 41 период → f=1/T, по возрастанию) либо частоты по сетке бинов
(`bin*fs/N` для `bin=1..N/4`).

## 7. Что портировать в Go (план)

Пакет `MTZ_Phoenix/internal/impedance` (чистый, без HTTP/RabbitMQ):
- `complex.go` — комплексная арифметика (можно `math/cmplx`), `MU0`, `IMPEDANCE_TO_AP3DMT`.
- `formats.go` — `ParseNativeBin`, `ParseDecimatedBin`, `ParseLegacyTsn` (бинарный разбор:
  `encoding/binary`, без больших аллокаций; 24-битные отсчёты — чтение вручную).
- `scale.go` — `NativeGains`, `NativeSampleToVolts`, `LegacyChannelScale` (те же таблицы BCM/ATTENUATOR_RATIO).
- `dsp.go` — `FFT` (radix-2 in-place на `[]complex128`), `HannWindow`, `LowpassFir`, `DecimateSeries`, `RotatePair`.
- `impedance.go` — `EstimateImpedanceSpectra(EstimateOptions) ([]Spectrum, error)` — точный порт
  `accumulate`/`solveAtBin`/`partialCoherence`.
- `units.go` — `ApparentResistivity`, `ImpedancePhaseDeg`, `HalfSpaceImpedance`, `ImpedanceToAP3DMT`.
- `profiles.go` — `BuildProfilesDat(stations, periods, opts) ([]byte, error)` — точный порт
  `formatRow`/`exp6` (проверять посимвольно с JS-реализацией на эталоне).
- `archive.go` — порт `phoenixArchive.js` (STANDARD_PERIODS, `streamToPhysicalUnits` с `EYLN`,
  `buildStationSpectra` — диапазон f∈[0.002fs, 0.4fs], высокочастотный поток выигрывает перекрытие,
  отбрасывание degenerate, `alignToPeriods`/`interpComplex`/`interpScalar`).

Тесты порта: переносить ассерты `MTZ_S/tests/js/phoenixImpedance.test.js` (синтетические
`makeNativeHeader/makeNativeFrame/makeLegacyBlock`), плюс бенчмарки `BenchmarkEstimateImpedance`
на ~690 000 отсчётах (реальный потолок «сырых» данных по заданию) и ~2400 Гц.
