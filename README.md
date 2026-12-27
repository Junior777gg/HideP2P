<img src="docs/logo_border.png" width="192">

# HideP2P
Библиотека для работы Peer-to-Peer на Kotlin.
## Быстрый старт (Пример использования)
Подключение
```kotlin
implementation(files("libs/HideP2P.jar"))
implementation("com.google.crypto.tink:tink:1.17.0")
implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
```
Вся работа с библиотекой сводится к простым шагам:
1. Создать менеджер
   '''kotlin
   val manager1 = P2PManager("temp", true){
      println("конец")
   }
   ```
   Где temp адрес папки для временных файлов, true разрешает досылку потерянных пакетов, лямбда(onEnd) вызывается при потере соединения.
2. Создать канал
   ```kotlin
   val channel = manager1.createConnection(P2PManager.getICEFromString(ice))
   ```
   Где ice это строка содержащая ip адреса и публичный ключ шифрования, переданная другой стороной и полученная ей так:
   ```kotlin manager2.getICECandidates()```
4. Обменяться данными
   ```kotlin
   channel.send(json, dataFile, bytes)
   ```
   Для отправки допускаются классы: String, ByteArray, File
5. Получить данные
   ```kotlin
   for(it in channel.receive){
   //обработка
   }
   ```
   it объект типа Message от которого наследуются Text, Bytes, Files имеющие cоответстующие свойства с данными
6. Порвать соединение
   ```kotlin
   manager.breakConnection(false)
   ```
   Где false разрешение уведомить другую сторону о разрыве соединения
## Важные ограничения (Что нужно знать)
### Мобильный интернет и Symmetric NAT:
> [!WARNING]  
> Данная библиотека использует UDP Hole Punching. Эта технология физически не работает, если оба устройства находятся за жестким мобильным Symmetric NAT (CGNAT) с агрессивной сменой портов. Обходится если обе стороны имеют ipv6
