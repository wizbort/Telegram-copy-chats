import os
import sys
import json
import asyncio
import time
import datetime as dt
from telethon import TelegramClient, events, errors
from telethon.tl.functions.messages import GetHistoryRequest
from datetime import datetime
from telethon.tl.types import PeerChannel, PeerChat, PeerUser

# Введите ваши данные
API_ID = 'PASTE' # Введите ваш API_ID
API_HASH = 'PASTE' # Введите ваш API_HASH
CHAT_ID = 'PASTE' # ID чата (число) или юзернейм/ссылка (например 't.me/channel_name', '@channel_name')
OUTPUT_FILE = 'chat_messages.txt' # Имя выходного файла
BATCH_SIZE = 100 # Количество сообщений в одном пакете для сохранения
MAX_CHUNK_SIZE = 30  # Максимальное количество ID в одном запросе для get_messages (телеграм ограничивает)

# Файл для сохранения оптимальных параметров запросов
RATE_CONFIG_FILE = 'telegram_rate_limits.json'

# Включение режима отладки для вывода подробной информации
DEBUG = True

def debug_print(message):
    """Выводит отладочную информацию, если включен режим отладки"""
    if DEBUG:
        print(f"[DEBUG] {message}")

# Начальные параметры для контроля скорости запросов
class RateLimiter:
    def __init__(self, config_file=RATE_CONFIG_FILE):
        self.config_file = config_file
        self.current_delay = 0.5  # Начальная задержка 0.5 секунды между запросами (уменьшена для ускорения)
        self.min_delay = 0.05  # Минимальная задержка уменьшена для более быстрой работы
        self.max_delay = 60.0  # Максимальная задержка 60 секунд
        self.delay_step = 0.05  # Шаг изменения задержки
        self.success_streak = 0  # Счетчик успешных запросов подряд
        self.flood_count = 0  # Счетчик ошибок флуда
        self.last_adjustment_time = time.time()  # Время последней корректировки задержки
        self.success_threshold = 30  # Уменьшено количество успешных запросов для ускорения адаптации
        self.stability_period = 300  # Период стабильной работы уменьшен до 5 минут
        self.request_types = {}  # Словарь для хранения задержек для разных типов запросов
        
        # Загрузка сохраненных настроек при запуске
        self.load_config()
    
    def load_config(self):
        """Загружает сохраненные настройки из файла конфигурации"""
        try:
            if os.path.exists(self.config_file):
                with open(self.config_file, 'r', encoding='utf-8') as f:
                    config = json.load(f)
                    self.current_delay = config.get('default_delay', self.current_delay)
                    self.request_types = config.get('request_types', {})
                    print(f"Загружены настройки скорости запросов: задержка {self.current_delay} сек")
        except Exception as e:
            print(f"Ошибка при загрузке настроек скорости: {e}")
    
    def save_config(self):
        """Сохраняет текущие настройки в файл конфигурации"""
        try:
            config = {
                'default_delay': self.current_delay,
                'request_types': self.request_types,
                'last_update': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            }
            
            with open(self.config_file, 'w', encoding='utf-8') as f:
                json.dump(config, f, indent=4)
                
            print(f"Настройки скорости запросов сохранены: задержка {self.current_delay} сек")
        except Exception as e:
            print(f"Ошибка при сохранении настроек скорости: {e}")
    
    def get_delay(self, request_type='default'):
        """Возвращает текущую задержку для указанного типа запроса"""
        if request_type in self.request_types:
            return self.request_types[request_type]
        return self.current_delay
    
    def record_success(self, request_type='default'):
        """Регистрирует успешный запрос и при необходимости корректирует задержку"""
        self.success_streak += 1
        current_time = time.time()
        
        # Если прошло достаточно времени стабильной работы, пробуем уменьшить задержку
        if self.success_streak >= self.success_threshold and (current_time - self.last_adjustment_time) >= self.stability_period:
            # Уменьшаем задержку, но не ниже минимальной
            old_delay = self.get_delay(request_type)
            if old_delay > self.min_delay:
                new_delay = max(self.min_delay, old_delay - self.delay_step)
                
                # Чем ближе к минимальной задержке, тем меньше шаг уменьшения
                if new_delay < 1.0:
                    precision_factor = 10  # На сколько знаков увеличиваем точность
                    new_delay = round(new_delay, precision_factor)
                
                if request_type == 'default':
                    self.current_delay = new_delay
                else:
                    self.request_types[request_type] = new_delay
                
                print(f"Задержка для {request_type} уменьшена: {old_delay} -> {new_delay} сек")
                self.last_adjustment_time = current_time
                self.success_streak = 0
                self.save_config()
    
    def record_flood_wait(self, seconds, request_type='default'):
        """Регистрирует ошибку FloodWait и увеличивает задержку"""
        self.flood_count += 1
        self.success_streak = 0
        
        # Увеличиваем задержку в зависимости от времени ожидания FloodWait
        old_delay = self.get_delay(request_type)
        # Если ожидание большое, делаем более значительное увеличение
        if seconds > 60:
            new_delay = old_delay * 2
        else:
            # Иначе делаем более плавное увеличение
            new_delay = old_delay + max(self.delay_step, seconds / 10)
        
        new_delay = min(self.max_delay, new_delay)  # Не превышаем максимальную задержку
        
        if request_type == 'default':
            self.current_delay = new_delay
        else:
            self.request_types[request_type] = new_delay
            
        print(f"Обнаружен FloodWait ({seconds} сек). Задержка для {request_type} увеличена: {old_delay} -> {new_delay} сек")
        self.save_config()
        
        # Возвращаем время ожидания для текущей ошибки
        return seconds
    
    async def sleep(self, request_type='default'):
        """Ожидает необходимое время перед следующим запросом"""
        delay = self.get_delay(request_type)
        await asyncio.sleep(delay)

# Создаем экземпляр лимитера
rate_limiter = RateLimiter()

# Кеш для информации о пользователях (чтобы не делать повторные запросы)
user_cache = {}

async def get_chat_messages():
    # Создаем клиент с актуальной версией API
    client = TelegramClient('telegram_session', API_ID, API_HASH, system_version="4.16.30-vxCUSTOM")
    await client.start()
    
    # Проверяем авторизацию
    if not await client.is_user_authorized():
        print('Необходимо авторизоваться. Вам будет отправлен код подтверждения.')
        phone = input('Введите ваш номер телефона: ')
        try:
            await client.send_code_request(phone)
            await client.sign_in(phone, input('Введите код подтверждения: '))
        except Exception as e:
            print(f'Ошибка авторизации: {e}')
            await client.disconnect()
            return
    
    # Обрабатываем входное значение: ID или ссылка/юзернейм
    entity = CHAT_ID
    try:
        # Пытаемся преобразовать в число, если это числовой ID
        chat_id = int(CHAT_ID)
        # Определяем тип чата по ID
        if chat_id < 0:
            # Отрицательные ID обычно принадлежат супергруппам или каналам
            if str(chat_id).startswith('-100'):
                entity = PeerChannel(int(str(chat_id)[4:]))
            else:
                entity = PeerChat(-chat_id)
        else:
            # Положительные ID обычно принадлежат пользователям
            entity = PeerUser(chat_id)
    except ValueError:
        # Если не числовой ID, обрабатываем как ссылку или юзернейм
        if CHAT_ID.startswith('https://t.me/') or CHAT_ID.startswith('t.me/'):
            entity = CHAT_ID.split('/')[-1]
        elif CHAT_ID.startswith('@'):
            entity = CHAT_ID[1:]

    try:
        # Получаем информацию о чате с контролем скорости
        print(f"Получение информации о чате {CHAT_ID}...")
        while True:
            try:
                chat = await client.get_entity(entity)
                rate_limiter.record_success('get_entity')
                break
            except errors.FloodWaitError as e:
                wait_time = rate_limiter.record_flood_wait(e.seconds, 'get_entity')
                print(f"Ожидание из-за FloodWait: {wait_time} секунд")
                await asyncio.sleep(wait_time)
            except Exception as e:
                print(f'Ошибка при получении информации о чате: {e}')
                await client.disconnect()
                return
    except Exception as e:
        print(f'Ошибка при получении информации о чате: {e}')
        await client.disconnect()
        return
    
    # Создаем файл и записываем заголовок
    chat_name = getattr(chat, 'title', getattr(chat, 'username', str(chat.id)))
    with open(OUTPUT_FILE, 'w', encoding='utf-8') as f:
        f.write(f'Сообщения из чата: {chat_name}\n')
        f.write(f'ID чата: {chat.id}\n')
        f.write(f'Дата выгрузки: {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}\n')
        f.write('-' * 80 + '\n\n')
    
    print('Определяю диапазон сообщений в чате...')
    
    # Получаем самое первое сообщение в чате (для определения диапазона)
    min_id = None
    max_id = None
    offset_id = 0
    first_message_id = None
    last_message_id = None
    
    try:
        # Сначала получаем последнее сообщение для определения верхней границы
        await rate_limiter.sleep('get_history')
        history = await client(GetHistoryRequest(
            peer=chat,
            offset_id=0,
            offset_date=None,
            add_offset=0,
            limit=1,
            max_id=0,
            min_id=0,
            hash=0
        ))
        rate_limiter.record_success('get_history')
        
        if history.messages:
            last_message_id = history.messages[0].id
            print(f"Последнее сообщение: ID {last_message_id}")
            
        # Теперь получаем первое сообщение - здесь нужно использовать большой offset
        # чтобы уйти как можно дальше назад в истории
        oldest_offset = 100000  # Большое значение для получения старых сообщений
        await rate_limiter.sleep('get_history')
        oldest_history = await client(GetHistoryRequest(
            peer=chat,
            offset_id=0,
            offset_date=None,
            add_offset=oldest_offset,  # Большой сдвиг для получения старых сообщений
            limit=1,
            max_id=0,
            min_id=0,
            hash=0
        ))
        rate_limiter.record_success('get_history')
        
        if oldest_history.messages:
            first_message_id = oldest_history.messages[0].id
            print(f"Предположительно первое сообщение: ID {first_message_id}")
        
        # Теперь ищем самое старое сообщение методом бинарного поиска
        # Это необходимо, так как offset может не дать нам точно первое сообщение
        
        low_id = 1  # Предполагаем, что ID сообщений начинаются с 1
        high_id = last_message_id if last_message_id else 1000000  # Верхняя граница
        
        if first_message_id and first_message_id > 1:
            # Если мы нашли какое-то старое сообщение, начинаем с него
            low_id = max(1, first_message_id - 1000)  # Проверяем немного раньше
        
        # Ограничим количество попыток бинарного поиска
        max_attempts = 10
        attempt = 0
        first_found = False
        
        while attempt < max_attempts and not first_found:
            mid_id = (low_id + high_id) // 2
            
            await rate_limiter.sleep('get_history')
            try:
                # Пытаемся получить сообщения около mid_id
                messages = await client.get_messages(chat, limit=2, min_id=mid_id - 1, max_id=mid_id + 1)
                rate_limiter.record_success('get_messages')
                
                if messages:
                    # Есть сообщения - значит мы еще не ушли слишком далеко назад
                    high_id = mid_id
                else:
                    # Нет сообщений - нужно искать в более новых
                    low_id = mid_id + 1
                
                # Проверяем, нет ли сообщений перед текущей точкой
                if low_id <= 5:  # Если мы близко к началу
                    messages = await client.get_messages(chat, limit=5, max_id=5)
                    if messages:
                        first_message_id = min(msg.id for msg in messages)
                        first_found = True
            except Exception as e:
                print(f"Ошибка при бинарном поиске: {e}")
                # При ошибке просто продолжаем со следующей итерацией
                low_id = mid_id + 100  # Пропускаем проблемную область
            
            attempt += 1
        
        # Если бинарный поиск не дал результатов, используем найденное ранее или просто начинаем с 1
        if not first_found:
            first_message_id = first_message_id if first_message_id else 1
        
        print(f"Найдено первое сообщение с ID: {first_message_id}")
        
        # Устанавливаем диапазон для загрузки
        min_id = first_message_id
        max_id = last_message_id if last_message_id else 0
        
    except errors.FloodWaitError as e:
        wait_time = rate_limiter.record_flood_wait(e.seconds, 'get_history')
        print(f"Ожидание из-за FloodWait: {wait_time} секунд")
        await asyncio.sleep(wait_time)
    except Exception as e:
        print(f"Ошибка при определении диапазона сообщений: {e}")
        # Если не удалось определить диапазон, используем значения по умолчанию
        min_id = 1
        max_id = 0
    
    # Словарь для хранения сообщений
    message_cache = {}
    messages_to_write = []
    total_messages = 0
    
    print(f'Начинаю загрузку и сохранение сообщений с ID {min_id} до {max_id if max_id else "последнего"}...')
    
    # Используем iter_messages для получения сообщений в хронологическом порядке
    try:
        debug_print("Запрашиваю сообщения в хронологическом порядке (от старых к новым)")
        
        # Устанавливаем параметры запроса
        offset_id = 0  # 0 для начала с самого старого сообщения
        chunk_size = MAX_CHUNK_SIZE
        
        # Используем reverse=True для получения сообщений от старых к новым
        async for message in client.iter_messages(chat, limit=None, reverse=True, offset_id=offset_id):
            # Сохраняем каждое сообщение в кеш
            msg_id = message.id
            msg_date = message.date.strftime('%Y-%m-%d %H:%M:%S')
            sender = message.sender_id
            
            debug_print(f"Получено сообщение с ID: {msg_id}, дата: {msg_date}")
            
            # Получаем информацию о пользователе из кеша или API
            if sender in user_cache:
                sender_name = user_cache[sender]
            else:
                try:
                    # Получаем информацию о пользователе
                    await rate_limiter.sleep('get_entity')
                    sender_entity = await client.get_entity(sender)
                    rate_limiter.record_success('get_entity')
                    
                    first_name = getattr(sender_entity, 'first_name', '') or ''
                    last_name = getattr(sender_entity, 'last_name', '') or ''
                    sender_name = f"{first_name} {last_name}".strip()
                    
                    if hasattr(sender_entity, 'username') and sender_entity.username:
                        sender_name += f' (@{sender_entity.username})'
                    if not sender_name.strip():
                        sender_name = f'User {sender}'
                    
                    # Сохраняем в кеш
                    user_cache[sender] = sender_name
                except errors.FloodWaitError as e:
                    wait_time = rate_limiter.record_flood_wait(e.seconds, 'get_entity')
                    print(f"Ожидание из-за FloodWait при получении информации о пользователе: {wait_time} секунд")
                    await asyncio.sleep(wait_time)
                    sender_name = f'User {sender}'
                    user_cache[sender] = sender_name
                except Exception as e:
                    debug_print(f"Ошибка при получении информации о пользователе {sender}: {e}")
                    sender_name = f'User {sender}'
                    user_cache[sender] = sender_name
                    
            text = message.message if message.message else '[МЕДИА]'
            
            msg_data = {
                'id': msg_id,
                'date': msg_date,
                'sender': sender_name,
                'sender_id': sender,
                'text': text,
                'is_reply': False,
                'reply_to_id': None,
                'reply_to_text': None,
                'reply_to_sender': None
            }
            
            # Если это ответ на другое сообщение
            if message.reply_to:
                reply_to_msg_id = message.reply_to.reply_to_msg_id
                msg_data['is_reply'] = True
                msg_data['reply_to_id'] = reply_to_msg_id
                
                # Если у нас уже есть сообщение, на которое ответили, добавляем информацию
                if reply_to_msg_id in message_cache:
                    reply_to = message_cache[reply_to_msg_id]
                    msg_data['reply_to_text'] = reply_to['text']
                    msg_data['reply_to_sender'] = reply_to['sender']
            
            # Сохраняем сообщение в кеш
            message_cache[msg_id] = msg_data
            messages_to_write.append(msg_data)
            
            # Если накопилось достаточно сообщений, записываем их
            if len(messages_to_write) >= BATCH_SIZE:
                debug_print(f"Записываю пакет из {len(messages_to_write)} сообщений")
                await write_messages_to_file(messages_to_write)
                messages_to_write = []
                
                # Очищаем кеш, оставляя только последние сообщения для поиска ответов
                if len(message_cache) > 500:
                    # Сортируем по ID и оставляем самые новые
                    sorted_ids = sorted(message_cache.keys())
                    for old_id in sorted_ids[:-500]:
                        del message_cache[old_id]
            
            # Увеличиваем счетчик общего количества сообщений
            total_messages += 1
            if total_messages % 50 == 0:
                print(f'Загружено {total_messages} сообщений...')
            
            # Делаем небольшую паузу для стабильности
            if total_messages % 10 == 0:
                await asyncio.sleep(0.1)
        
    except errors.FloodWaitError as e:
        wait_time = rate_limiter.record_flood_wait(e.seconds, 'get_history')
        print(f"Ожидание из-за FloodWait: {wait_time} секунд")
        await asyncio.sleep(wait_time)
    except Exception as e:
        print(f"Критическая ошибка: {e}")
    
    # Записываем оставшиеся сообщения
    if messages_to_write:
        await write_messages_to_file(messages_to_write)
    
    print(f'Всего сохранено {total_messages} сообщений в файл {OUTPUT_FILE}')
    # Сохраняем окончательные настройки скорости
    rate_limiter.save_config()
    await client.disconnect()

async def write_messages_to_file(messages):
    """Записывает пакет сообщений в файл, объединяя последовательные сообщения от одного пользователя"""
    if not messages:
        return
    
    # Сортируем сообщения по ID перед записью (хронологически от старых к новым)
    sorted_messages = sorted(messages.copy(), key=lambda x: x['id'])
    
    debug_print(f"Подготовка к записи {len(sorted_messages)} сообщений (ID от {sorted_messages[0]['id']} до {sorted_messages[-1]['id']})")
    
    # Группируем последовательные сообщения от одного автора
    grouped_messages = []
    current_group = None
    
    for msg in sorted_messages:
        # Если это сообщение с reply, обрабатываем его отдельно
        if msg['is_reply'] and msg['reply_to_text']:
            # Если был активный группированный блок, сохраняем его
            if current_group:
                grouped_messages.append(current_group)
                current_group = None
            
            # Добавляем сообщение с reply как отдельное
            grouped_messages.append(msg)
        else:
            # Проверяем, можно ли добавить к текущей группе
            if (current_group and 
                current_group['sender_id'] == msg['sender_id'] and 
                not current_group['is_reply']):
                # Добавляем текст к существующей группе с разделителем
                current_group['text'] += f"; {msg['text']}"
                # Обновляем время до последнего сообщения в группе
                current_group['date'] = msg['date']
            else:
                # Если был активный группированный блок, сохраняем его
                if current_group:
                    grouped_messages.append(current_group)
                
                # Создаем новую группу
                current_group = msg.copy()
    
    # Добавляем последнюю группу, если она есть
    if current_group:
        grouped_messages.append(current_group)
    
    debug_print(f"После группировки: {len(grouped_messages)} сообщений для записи")
    
    # Записываем сгруппированные сообщения в файл
    try:
        with open(OUTPUT_FILE, 'a', encoding='utf-8') as f:
            for msg in grouped_messages:
                if msg['is_reply'] and msg['reply_to_text']:
                    f.write(f'[{msg["date"]}] {msg["sender"]}:\n')
                    f.write(f'>> Ответ на сообщение от {msg["reply_to_sender"]}:\n')
                    f.write(f'>> {msg["reply_to_text"]}\n')
                    f.write(f'{msg["text"]}\n\n')
                else:
                    f.write(f'[{msg["date"]}] {msg["sender"]}:\n')
                    f.write(f'{msg["text"]}\n\n')
    except Exception as e:
        print(f"Ошибка при записи в файл: {e}")
    
    # Очищаем список сообщений
    messages.clear()

if __name__ == '__main__':
    # Запускаем асинхронную функцию
    asyncio.run(get_chat_messages()) 