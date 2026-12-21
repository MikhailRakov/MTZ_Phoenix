# MTZ_Phoenix

Сервис преобразования временных рядов МТЗ Phoenix в тензор импеданса (Profiles.dat для AP3DMT).
Очередь RabbitMQ `impedance_queue`, отдельный консьюмер, API постановки задач и выдачи статуса/результата.

Указания по реализации и форматам — в `docs/`:
- `docs/01-phoenix-formats.md` — форматы файлов Phoenix (.TSn/.TBL/.CLB/.CLC/.FCn/EDI) и параметры обработки;
- `docs/02-impedance-dsp.md` — DSP-конвейер «временные ряды → тензор импеданса → Profiles.dat»;
- `docs/03-impedance-queue-plan.md` — архитектура очереди `impedance_queue`, API, хранилище, тесты, деплой.
