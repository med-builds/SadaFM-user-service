import 'dart:convert';
import 'dart:io';
import 'package:matrix/matrix.dart';
import 'package:sqflite_common_ffi/sqflite_ffi.dart';
import 'package:vodozemac/vodozemac.dart' as vod;

Future<void> main() async {
  final session = jsonDecode(Platform.environment['SADA_TEST_SESSION']!) as Map;
  await vod.init(libraryPath: './libs/');
  final db = await MatrixSdkDatabase.init(
    'sada-synthetic',
    database: await databaseFactoryFfi.openDatabase(inMemoryDatabasePath),
  );
  final client = Client('sada-synthetic', database: db, logLevel: Level.error);
  await client
      .init(
        newToken: session['access_token'] as String,
        newHomeserver: Uri.parse('http://127.0.0.1:18081'),
        newUserID: UserId(session['user_id'] as String),
        newDeviceID: DeviceId(session['device_id'] as String),
      )
      .timeout(const Duration(seconds: 45));
  stdout.writeln(jsonEncode({'ready': true}));
  await for (final line
      in stdin.transform(utf8.decoder).transform(const LineSplitter())) {
    final command = jsonDecode(line) as Map;
    try {
      final roomId = RoomId(command['room'] as String);
      Object? value;
      switch (command['op']) {
        case 'join':
          await client.joinRoom(roomId);
          for (var i = 0; i < 80; i++) {
            if (client.getRoomById(roomId)?.membership == Membership.join) {
              break;
            }
            await Future<void>.delayed(const Duration(milliseconds: 250));
          }
          if (client.getRoomById(roomId)?.membership != Membership.join) {
            throw StateError('join did not synchronize');
          }
        case 'send':
          final room = client.getRoomById(roomId)!;
          if (!room.encrypted) throw StateError('unencrypted room');
          value = await room.sendTextEvent(
            command['text'] as String,
            parseCommands: false,
            parseMarkdown: false,
          );
          if (value == null) throw StateError('no event ID');
        case 'read':
          final room = client.getRoomById(roomId)!;
          final id = EventId(command['id'] as String);
          for (var i = 0; i < 80; i++) {
            final event = await room.getEventById(id);
            if (event?.content['msgtype'] == 'm.text') {
              value = event!.content['body'];
              break;
            }
            await Future<void>.delayed(const Duration(milliseconds: 250));
          }
          if (value == null) throw StateError('no decrypted event');
        default:
          throw ArgumentError('unknown op');
      }
      stdout.writeln(jsonEncode({'ok': true, 'value': value}));
    } catch (e) {
      stdout.writeln(
        jsonEncode({
          'ok': false,
          'error': e.runtimeType.toString(),
          'detail': e is StateError ? e.message : '',
        }),
      );
    }
  }
  await client.dispose();
}
