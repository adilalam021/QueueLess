import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:queueless/main.dart';

void main() {
  testWidgets('QueueLess home screen renders', (WidgetTester tester) async {
    await tester.pumpWidget(const QueueLessApp());

    expect(find.text('QueueLess'), findsOneWidget);
    expect(find.text('Hello, Student 👋'), findsOneWidget);
    expect(find.text('Available services'), findsOneWidget);
  });

  testWidgets('Tapping College Office opens its details screen', (
    WidgetTester tester,
  ) async {
    await tester.pumpWidget(const QueueLessApp());

    final serviceFinder = find.text('College Office');

    // Scroll the home screen until the service card is visible.
    await tester.scrollUntilVisible(
      serviceFinder,
      200,
      scrollable: find.byType(Scrollable).first,
    );

    // Tap the visible service card.
    await tester.tap(serviceFinder);
    await tester.pumpAndSettle();

    expect(find.text('Estimated waiting time'), findsOneWidget);
    expect(find.text('Join Queue'), findsOneWidget);
  });
}
