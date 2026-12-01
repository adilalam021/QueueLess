import 'dart:async'; // Gives us Future, Stream and StreamSubscription (async programming tools)

import 'package:cloud_firestore/cloud_firestore.dart'; // Firestore database (stores queues and tokens)
import 'package:firebase_auth/firebase_auth.dart'; // Firebase login / logout / current user
import 'package:firebase_core/firebase_core.dart'; // Needed to initialize Firebase at startup
import 'package:flutter/material.dart'; // Flutter's Material Design widgets (UI building blocks)

import 'auth_screen.dart'; // Our own login/sign-up screen (AuthScreen)
import 'firebase_options.dart'; // Auto-generated Firebase config for each platform

Future<void> main() async { // App entry point; async because Firebase setup takes time
  WidgetsFlutterBinding.ensureInitialized(); // Makes sure Flutter engine is ready before using plugins

  await Firebase.initializeApp( // Connects the app to our Firebase project, wait until done
    options: DefaultFirebaseOptions.currentPlatform, // Picks config for Android/iOS/web automatically
  ); // End of Firebase init

  runApp(const QueueLessApp()); // Starts the app by showing the root widget
} // End of main

class QueueLessApp extends StatelessWidget { // Root widget; stateless because it holds no changing data itself
  const QueueLessApp({super.key}); // Constructor (const = efficient, key identifies the widget)

  @override // We are overriding the parent's build method
  Widget build(BuildContext context) { // Describes what the UI looks like
    return MaterialApp( // Top-level app widget providing theme, navigation, etc.
      title: 'QueueLess', // App name (used by the OS task switcher)
      debugShowCheckedModeBanner: false, // Hides the red "DEBUG" ribbon
      theme: ThemeData( // Global look of the app
        colorScheme: ColorScheme.fromSeed( // Generates a whole colour palette from one colour
          seedColor: const Color(0xFF3157D5), // Our brand blue
        ), // End of colorScheme
        useMaterial3: true, // Use the newer Material 3 design
      ), // End of theme
      home: StreamBuilder<User?>( // First screen decided by login state; rebuilds whenever it changes
        stream: FirebaseAuth.instance.authStateChanges(), // Emits the User on login and null on logout
        builder: (context, snapshot) { // Runs every time the auth stream emits
          if (snapshot.connectionState == ConnectionState.waiting) { // Still checking if someone is logged in
            return const Scaffold( // Basic page layout
              body: Center(child: CircularProgressIndicator()), // Show a centered loading spinner
            ); // End of loading Scaffold
          } // End of waiting check


if (snapshot.hasData) { // A user is logged in
  return FutureBuilder<bool>( // Wait for an async answer: "is this user staff?"
    future: isCurrentUserStaff(), // Checks the 'staff' collection in Firestore
    builder: (context, staffSnapshot) { // Runs as the future progresses
      if (staffSnapshot.connectionState == ConnectionState.waiting) { // Staff check not finished
        return const Scaffold( // Page layout
          body: Center( // Centre the child
            child: CircularProgressIndicator(), // Loading spinner
          ), // End of Center
        ); // End of Scaffold
      } // End of waiting check

      if (staffSnapshot.data == true) { // User is staff
        return const StaffDashboardScreen(); // Show the staff dashboard
      } // End of staff check

      return const HomeScreen(); // Otherwise show the normal customer home screen
    }, // End of inner builder
  ); // End of FutureBuilder
} // End of hasData check


          return const AuthScreen(); // No user logged in, so show the login screen
        }, // End of auth builder
      ), // End of StreamBuilder
    ); // End of MaterialApp
  } // End of build
} // End of QueueLessApp

// -------------------- SERVICES --------------------

class QueueService { // Simple data class describing one service (College Office, Clinic...)
  final String name; // Service name shown in UI and used to pick the Firestore document
  final String description; // Short description of the service
  final String wait; // Text showing average wait (static, just for display)
  final IconData icon; // Icon shown for this service
  final Color color; // Background colour for the icon

  const QueueService({ // Constructor; const so the objects are compile-time constants
    required this.name, // Name must be given
    required this.description, // Description must be given
    required this.wait, // Wait text must be given
    required this.icon, // Icon must be given
    required this.color, // Colour must be given
  }); // End of constructor
} // End of QueueService

const services = [ // Global list of all services the app offers
  QueueService( // Service 1
    name: 'College Office', // Name
    description: 'Certificates, documents and student records', // What it handles
    wait: '12 min average', // Display-only average wait
    icon: Icons.school_outlined, // School icon
    color: Color(0xFFE5EBFF), // Light blue background
  ), // End service 1
  QueueService( // Service 2
    name: 'Clinic', // Name
    description: 'Join the waiting line for a consultation', // What it handles
    wait: '20 min average', // Display-only average wait
    icon: Icons.local_hospital_outlined, // Hospital icon
    color: Color(0xFFFFE9E6), // Light red background
  ), // End service 2
  QueueService( // Service 3
    name: 'Service Centre', // Name
    description: 'Help desk and general enquiries', // What it handles
    wait: '8 min average', // Display-only average wait
    icon: Icons.support_agent_outlined, // Support agent icon
    color: Color(0xFFDDF6EA), // Light green background
  ), // End service 3
]; // End of services list

// -------------------- QUEUE TOKEN --------------------

class QueueToken { // Data class for one customer's ticket in a queue
  final String id; // Firestore document ID of the token
  final String number; // Human-readable ticket number like CO-001
  final QueueService service; // Which service this token belongs to
  final int position; // How many people are waiting ahead of this token
  final int estimatedWait; // Estimated wait in minutes

  QueueToken({ // Constructor
    required this.id, // ID required
    required this.number, // Number required
    required this.service, // Service required
    required this.position, // Position required
    required this.estimatedWait, // Estimated wait required
  }); // End of constructor
} // End of QueueToken

// -------------------- FIRESTORE QUEUE MANAGER --------------------


class QueueManager extends ChangeNotifier { // Central logic class; ChangeNotifier lets the UI rebuild when data changes
  final FirebaseFirestore _db = FirebaseFirestore.instance; // Handle to the Firestore database
  final FirebaseAuth _auth = FirebaseAuth.instance; // Handle to Firebase Auth

  final List<QueueToken> _tokens = []; // Current user's active tokens (private list)
  final List<StreamSubscription<QuerySnapshot<Map<String, dynamic>>>>
      _queueSubscriptions = []; // Live listeners, one per service (kept so we can cancel them)
  final Map<String, QuerySnapshot<Map<String, dynamic>>> _queueSnapshots = {}; // Latest waiting-tokens data per queue ID

  StreamSubscription<User?>? _authSubscription; // Listener for login/logout changes
  bool _loading = true; // True while data is being loaded
  String? _error; // Error message to show (null = no error)

  QueueManager() { // Constructor runs when the manager is created
    _authSubscription = _auth.authStateChanges().listen(_listenToUser); // On every login/logout, call _listenToUser
  } // End of constructor

  List<QueueToken> get tokens => List.unmodifiable(_tokens); // Read-only copy so UI can't edit our list
  bool get isLoading => _loading; // Lets UI know if we're loading
  String? get error => _error; // Lets UI read the error message

  String _queueId(QueueService service) { // Converts a service to its Firestore document ID
    switch (service.name) { // Choose based on the service name
      case 'College Office': // If College Office
        return 'college_office'; // Its document ID
      case 'Clinic': // If Clinic
        return 'clinic'; // Its document ID
      case 'Service Centre': // If Service Centre
        return 'service_centre'; // Its document ID
      default: // Anything else
        throw ArgumentError('Unknown queue service: ${service.name}'); // Crash loudly: this is a programming error
    } // End of switch
  } // End of _queueId

  String _prefix(QueueService service) { // Gives the letter prefix used in token numbers
    switch (service.name) { // Choose based on the service name
      case 'College Office': // If College Office
        return 'CO'; // Tokens look like CO-001
      case 'Clinic': // If Clinic
        return 'CL'; // Tokens look like CL-001
      case 'Service Centre': // If Service Centre
        return 'SC'; // Tokens look like SC-001
      default: // Unknown service
        throw ArgumentError('Unknown queue service: ${service.name}'); // Programming error
    } // End of switch
  } // End of _prefix

  CollectionReference<Map<String, dynamic>> _sharedTokens(
    QueueService service,
  ) { // Returns the Firestore path queues/{id}/tokens for a service
    return _db
        .collection('queues') // Top-level 'queues' collection
        .doc(_queueId(service)) // The document for this service
        .collection('tokens'); // Sub-collection holding all tokens
  } // End of _sharedTokens

  Future<void> _listenToUser(User? user) async { // Called whenever login state changes
    for (final subscription in _queueSubscriptions) { // Go through old listeners
      await subscription.cancel(); // Stop each one to avoid leaks / old-user data
    } // End of loop
    _queueSubscriptions.clear(); // Empty the listener list
    _queueSnapshots.clear(); // Forget old queue data
    _tokens.clear(); // Forget old tokens
    _loading = true; // Mark as loading again
    _error = null; // Clear any old error
    notifyListeners(); // Tell the UI to rebuild

    if (user == null) { // User logged out
      _loading = false; // Nothing to load
      notifyListeners(); // Update UI
      return; // Stop here
    } // End of null check

    for (final service in services) { // Set up a live listener for every service
      final subscription = _sharedTokens(service) // Tokens collection of this service
          .where('status', isEqualTo: 'waiting') // Only people still waiting
          .snapshots() // Live stream: fires on every change in Firestore
          .listen(
        (snapshot) { // Runs whenever the waiting list changes
          _queueSnapshots[_queueId(service)] = snapshot; // Save the latest data for this queue
          _rebuildMyTokens(); // Recalculate the user's tokens and positions
        }, // End of data handler
        onError: (Object error) { // Runs if Firestore fails (e.g., permission denied)
          _loading = false; // Stop loading
          _error =
              'Could not load shared queues. Check Firestore rules and connection.'; // Message for UI
          notifyListeners(); // Update UI
        }, // End of error handler
      ); // End of listen
      _queueSubscriptions.add(subscription); // Store it so we can cancel it later
    } // End of services loop
  } // End of _listenToUser

  void _rebuildMyTokens() { // Works out which waiting tokens belong to the current user
    final user = _auth.currentUser; // Who is logged in
    if (user == null) { // Nobody
      _tokens.clear(); // No tokens
      _loading = false; // Not loading
      notifyListeners(); // Update UI
      return; // Stop
    } // End of null check

    final updated = <QueueToken>[]; // Temporary list for the new result

    for (final service in services) { // Check each service
      final snapshot = _queueSnapshots[_queueId(service)]; // Latest waiting data for it
      if (snapshot == null) continue; // Not loaded yet, skip

      final waitingDocs = snapshot.docs.toList() // Copy docs into a sortable list
        ..sort((a, b) { // Sort by queue order (cascade ..)
          final aSequence = a.data()['sequence'] as int? ?? 0; // A's sequence number (0 if missing)
          final bSequence = b.data()['sequence'] as int? ?? 0; // B's sequence number
          final sequenceOrder = aSequence.compareTo(bSequence); // Smaller sequence = joined earlier
          if (sequenceOrder != 0) return sequenceOrder; // Different sequences: use that order
          return a.id.compareTo(b.id); // Tie-breaker: document ID
        }); // End of sort

      for (var index = 0; index < waitingDocs.length; index++) { // Walk through the sorted queue
        final doc = waitingDocs[index]; // Current token document
        final data = doc.data(); // Its fields
        if (data['userId'] != user.uid) continue; // Skip tokens owned by other people

        updated.add( // Add this user's token to the result
          QueueToken(
            id: doc.id, // Firestore ID
            number: data['number'] as String? ?? '', // Ticket number (empty if missing)
            service: service, // Which service
            // This is the count of waiting customers ahead, not the ticket number.
            position: index, // Index in sorted list = people ahead
            estimatedWait: index * 5, // Assume 5 minutes per person
          ), // End of QueueToken
        ); // End of add
      } // End of docs loop
    } // End of services loop

    _tokens
      ..clear() // Remove old tokens
      ..addAll(updated); // Insert the fresh ones
    _loading = _queueSnapshots.length < services.length; // Still loading until every queue has reported
    _error = null; // Clear error since data arrived
    notifyListeners(); // Tell the UI to rebuild
  } // End of _rebuildMyTokens
  Stream<DocumentSnapshot<Map<String, dynamic>>> queueStatus(
    QueueService service,
  ) { // Live stream of a queue's main document (holds servingNumber)
    return _db.collection('queues').doc(_queueId(service)).snapshots(); // Listen to that document
  } // End of queueStatus

Stream<QuerySnapshot<Map<String, dynamic>>> waitingTokens(
  QueueService service,
) { // Live stream of all waiting tokens (used by staff dashboard)
  return _sharedTokens(service) // Tokens of this service
      .where('status', isEqualTo: 'waiting') // Only waiting ones
      .snapshots(); // Live updates
} // End of waitingTokens


  /// Calls the earliest waiting token for a service.
  /// Restrict this action to authorized staff before production use.
  Future<void> callNext(QueueService service) async { // Staff action: serve the next customer
    final queueRef = _db.collection('queues').doc(_queueId(service)); // Reference to the queue document
    final tokensRef = queueRef.collection('tokens'); // Reference to its tokens

    // Collection queries must run outside Firestore transaction callbacks.
    final waitingSnapshot = await tokensRef
        .where('status', isEqualTo: 'waiting') // Only waiting tokens
        .get(); // One-time fetch (not live)

    final ordered = waitingSnapshot.docs.toList() // Copy to a sortable list
      ..sort((a, b) { // Sort oldest first
        final aSequence = a.data()['sequence'] as int? ?? 0; // A's sequence
        final bSequence = b.data()['sequence'] as int? ?? 0; // B's sequence
        final order = aSequence.compareTo(bSequence); // Compare
        return order != 0 ? order : a.id.compareTo(b.id); // Tie-break by ID
      }); // End of sort

    if (ordered.isEmpty) { // Nobody waiting
      throw StateError('There are no waiting customers.'); // Error shown in a snackbar
    } // End of empty check

    final nextDoc = ordered.first; // The earliest waiting token
    final nextData = nextDoc.data(); // Its fields
    final nextSequence = nextData['sequence'] as int? ?? 0; // Its sequence number
    final nextNumber = nextData['number'] as String? ?? ''; // Its display number

    await _db.runTransaction((transaction) async { // Transaction = all-or-nothing safe update
      final queueSnapshot = await transaction.get(queueRef); // Read queue doc inside the transaction
      final tokenSnapshot = await transaction.get(nextDoc.reference); // Read the token again (latest version)

      if (!tokenSnapshot.exists) { // Token deleted meanwhile
        throw StateError('The selected token no longer exists. Please try again.'); // Abort
      } // End of exists check

      final tokenData = tokenSnapshot.data()!; // Token fields (! = we know it exists)
      final queueData = queueSnapshot.data() ?? <String, dynamic>{}; // Queue fields or empty map
      final currentServingSequence =
          queueData['servingSequence'] as int? ?? 0; // Sequence being served now
      final currentServingNumber =
          queueData['servingNumber'] as String?; // Number being served now

      if (currentServingNumber != null && currentServingNumber.isNotEmpty) { // Someone is already being served
        throw StateError(
          'Complete the currently serving customer before calling the next one.',
        ); // Must finish them first
      } // End of check

      if (tokenData['status'] != 'waiting' ||
          nextSequence <= currentServingSequence) { // Token changed or is out of order
        throw StateError('The queue changed. Please try again.'); // Abort
      } // End of check

      transaction.update(nextDoc.reference, { // Update the token
        'status': 'serving', // Mark as being served
        'calledAt': FieldValue.serverTimestamp(), // Record the time using the server clock
      }); // End of token update
      transaction.set( // Update the queue document
        queueRef,
        {
          'servingSequence': nextSequence, // Remember which sequence is being served
          'servingNumber': nextNumber, // Remember the number (shown to everyone)
          'updatedAt': FieldValue.serverTimestamp(), // Last updated time
        }, // End of data
        SetOptions(merge: true), // Merge: don't erase other fields
      ); // End of set
    }); // End of transaction
  } // End of callNext

  /// Marks the currently serving customer as completed and records the time.

/// Marks the currently serving customer as completed
/// and records the completion time in Firestore.

  /// Completes the currently serving customer.
  Future<void> completeCurrentService(QueueService service) async { // Staff action: finish current customer
    final queueRef = _db.collection('queues').doc(_queueId(service)); // Queue document reference
    final tokensRef = queueRef.collection('tokens'); // Tokens sub-collection

    // Read the current queue information.
    final queueSnapshot = await queueRef.get(); // One-time read of queue doc
    final queueData = queueSnapshot.data(); // Its fields (may be null)

    final servingNumber = queueData?['servingNumber'] as String?; // Number being served
    final servingSequence = queueData?['servingSequence'] as int?; // Sequence being served

    if (servingNumber == null || servingSequence == null) { // Nobody being served
      throw StateError('There is no customer currently being served.'); // Error
    } // End of check

    // Find the token currently being served.
    final servingSnapshot = await tokensRef
        .where('status', isEqualTo: 'serving') // Status must be serving
        .where('sequence', isEqualTo: servingSequence) // And match the sequence
        .limit(1) // Only need one result
        .get(); // Run the query

    if (servingSnapshot.docs.isEmpty) { // Not found
      throw StateError('Could not find the currently serving customer.'); // Error
    } // End of check

    final servingDoc = servingSnapshot.docs.first; // The token being served

    await _db.runTransaction((transaction) async { // Safe all-or-nothing update
      final latestQueue = await transaction.get(queueRef); // Re-read queue doc
      final latestToken = await transaction.get(servingDoc.reference); // Re-read token

      final latestData = latestQueue.data(); // Queue fields

      if (!latestToken.exists ||
          latestToken.data()?['status'] != 'serving' ||
          latestData?['servingNumber'] != servingNumber ||
          latestData?['servingSequence'] != servingSequence) { // Something changed since we looked
        throw StateError(
          'The serving customer changed. Please try again.',
        ); // Abort
      } // End of check

      // Mark the customer as completed.
      transaction.update(servingDoc.reference, {
        'status': 'completed', // New status
        'completedAt': FieldValue.serverTimestamp(), // Completion time
      }); // End of token update

      // Clear the current serving information.
      transaction.update(queueRef, {
        'servingNumber': FieldValue.delete(), // Remove field: nobody is being served
        'servingSequence': FieldValue.delete(), // Remove field
        'updatedAt': FieldValue.serverTimestamp(), // Last updated time
      }); // End of queue update
    }); // End of transaction
  } // End of completeCurrentService
  QueueToken? tokenFor(QueueService service) { // Finds the user's token for a given service (or null)
    for (final token in _tokens) { // Check each of the user's tokens
      if (token.service.name == service.name) return token; // Match by service name
    } // End of loop
    return null; // No token for this service
  } // End of tokenFor

  Future<QueueToken> joinQueue(QueueService service) async { // Customer action: take a new token
    final user = _auth.currentUser; // Current user
    if (user == null) { // Not logged in
      throw StateError('Please sign in before joining a queue.'); // Error
    } // End of check

    final tokenCollection = _sharedTokens(service); // Tokens collection of this service
    final queueRef = _db.collection('queues').doc(_queueId(service)); // Queue document
    final counterRef = queueRef.collection('_internal').doc('counter'); // Doc storing the next ticket number

    // Avoid creating another active token for the same user and service.
    final existing = await tokenCollection
        .where('userId', isEqualTo: user.uid) // This user's tokens
        .where('status', isEqualTo: 'waiting') // That are still waiting
        .limit(1) // One is enough to know
        .get(); // Run the query

    if (existing.docs.isNotEmpty) { // User already has a waiting token
      final doc = existing.docs.first; // That token
      final data = doc.data(); // Its fields
      final snapshot = _queueSnapshots[_queueId(service)]; // Cached live queue data
      var peopleAhead = data['position'] as int? ?? 0; // Fallback: stored position
      if (snapshot != null) { // If live data is available
        final ordered = snapshot.docs.toList() // Copy docs
          ..sort((a, b) =>
              ((a.data()['sequence'] as int? ?? 0).compareTo(
                b.data()['sequence'] as int? ?? 0,
              ))); // Sort by sequence
        final index = ordered.indexWhere((item) => item.id == doc.id); // Find our token's place
        if (index >= 0) peopleAhead = index; // Use it as people ahead
      } // End of snapshot check
      return QueueToken( // Return the existing token instead of making a new one
        id: doc.id, // ID
        number: data['number'] as String? ?? '', // Ticket number
        service: service, // Service
        position: peopleAhead, // People ahead
        estimatedWait: peopleAhead * 5, // 5 min each
      ); // End of QueueToken
    } // End of existing check

    late int assignedNumber; // Will be set inside the transaction (late = assigned later)
    final tokenRef = tokenCollection.doc(); // New document with an auto-generated ID

    // Firestore transactions serialize increments to the shared counter.
    await _db.runTransaction((transaction) async { // Transaction avoids two users getting the same number
      final counterSnapshot = await transaction.get(counterRef); // Read the counter
      final nextNumber = counterSnapshot.data()?['nextNumber'] as int? ?? 1; // Next number (starts at 1)
      assignedNumber = nextNumber; // Remember it for after the transaction

      transaction.set(counterRef, {'nextNumber': nextNumber + 1}); // Increase the counter
      transaction.set(tokenRef, { // Create the new token
        'userId': user.uid, // Owner of the token
        'number':
            '${_prefix(service)}-${assignedNumber.toString().padLeft(3, '0')}', // e.g. CO-007 (padLeft adds zeros)
        'serviceName': service.name, // Service name
        'status': 'waiting', // Starts as waiting
        'sequence': assignedNumber, // Used for ordering
        'position': 0, // Placeholder, real position is computed live
        'estimatedWait': 0, // Placeholder
        'createdAt': FieldValue.serverTimestamp(), // Creation time
      }); // End of token creation
    }); // End of transaction

    return QueueToken( // Return the new token to the UI
      id: tokenRef.id, // Generated ID
      number: '${_prefix(service)}-${assignedNumber.toString().padLeft(3, '0')}', // Same formatted number
      service: service, // Service
      // The live listener will calculate the actual position from all waiting tokens.
      position: 0, // Placeholder
      estimatedWait: 0, // Placeholder
    ); // End of QueueToken
  } // End of joinQueue

  Future<void> cancelToken(QueueToken token) async { // Customer action: leave the queue
    final user = _auth.currentUser; // Current user
    if (user == null) { // Not logged in
      throw StateError('Please sign in before cancelling a queue token.'); // Error
    } // End of check

    final tokenRef = _sharedTokens(token.service).doc(token.id); // Reference to this token
    await _db.runTransaction((transaction) async { // Safe update
      final snapshot = await transaction.get(tokenRef); // Read the token
      if (!snapshot.exists) { // Gone
        throw StateError('This token no longer exists.'); // Error
      } // End of check

      final data = snapshot.data()!; // Token fields
      if (data['userId'] != user.uid) { // Someone else's token
        throw StateError('You can only cancel your own token.'); // Security check
      } // End of check
      if (data['status'] != 'waiting') { // Already served/cancelled
        throw StateError('This token is no longer waiting.'); // Error
      } // End of check

      transaction.update(tokenRef, { // Mark as cancelled (not deleted, keeps history)
        'status': 'cancelled', // New status
        'cancelledAt': FieldValue.serverTimestamp(), // Cancel time
      }); // End of update
    }); // End of transaction
  } // End of cancelToken

  @override // Overriding ChangeNotifier's dispose
  void dispose() { // Cleanup when the manager is destroyed
    _authSubscription?.cancel(); // Stop listening to auth changes
    for (final subscription in _queueSubscriptions) { // Each queue listener
      subscription.cancel(); // Stop it to prevent memory leaks
    } // End of loop
    super.dispose(); // Run the parent's cleanup
  } // End of dispose
} // End of QueueManager

final queueManager = QueueManager(); // One global instance shared by all screens

Future<bool> isCurrentUserStaff() async { // Checks whether the logged-in user is staff
  final user = FirebaseAuth.instance.currentUser; // Current user
  if (user == null) return false; // Not logged in = not staff

  try { // Firestore may fail, so protect with try/catch
    final doc = await FirebaseFirestore.instance
        .collection('staff') // 'staff' collection
        .doc(user.uid) // Document named by the user's ID
        .get(); // Read it once

    return doc.exists && doc.data()?['enabled'] == true; // Staff only if doc exists and enabled is true
  } catch (_) { // Any error
    return false; // Treat as not staff (safe default)
  } // End of try/catch
} // End of isCurrentUserStaff


// -------------------- HOME SCREEN --------------------

class HomeScreen extends StatefulWidget { // Customer home; stateful because the selected tab changes
  const HomeScreen({super.key}); // Constructor

  @override
  State<HomeScreen> createState() => _HomeScreenState(); // Creates the state object holding changing data
} // End of HomeScreen


class _HomeScreenState extends State<HomeScreen> { // State class (underscore = private to this file)
  int _selectedTab = 0; // 0 = Home tab, 1 = My Queue tab

  late Future<bool> _staffFuture; // Staff check result, assigned in initState

  @override
  void initState() { // Runs once when the screen is created
    super.initState(); // Always call parent first
    _staffFuture = isCurrentUserStaff(); // Start the staff check once (not on every rebuild)
  } // End of initState

  Future<void> _logout() async { // Signs the user out
    try { // Handle errors
      await FirebaseAuth.instance.signOut(); // Firebase sign-out; StreamBuilder then shows AuthScreen
    } catch (e) { // If it fails
      if (!mounted) return; // Don't use context if the screen is gone

      ScaffoldMessenger.of(context).showSnackBar( // Show a small message at the bottom
        SnackBar(content: Text('Could not sign out: $e')), // Error text
      ); // End of snackbar
    } // End of try/catch
  } // End of _logout

  @override
  Widget build(BuildContext context) { // Builds the screen
    return Scaffold( // Page structure (body + bottom bar)
      body: SafeArea( // Keeps content away from notches / status bar
        child: _selectedTab == 0
            ? _buildHome() // Tab 0: home content
            : const MyQueueScreen(), // Tab 1: My Queue screen
      ), // End of SafeArea
      bottomNavigationBar: NavigationBar( // Bottom tab bar (Material 3)
        selectedIndex: _selectedTab, // Which tab is highlighted
        onDestinationSelected: (index) { // When a tab is tapped
          setState(() => _selectedTab = index); // Update tab and rebuild
        }, // End of callback
        destinations: const [ // The tabs
          NavigationDestination( // Tab 1
            icon: Icon(Icons.home_outlined), // Unselected icon
            selectedIcon: Icon(Icons.home), // Selected icon
            label: 'Home', // Label
          ), // End tab 1
          NavigationDestination( // Tab 2
            icon: Icon(Icons.confirmation_number_outlined), // Unselected icon
            selectedIcon: Icon(Icons.confirmation_number), // Selected icon
            label: 'My Queue', // Label
          ), // End tab 2
        ], // End destinations
      ), // End NavigationBar
    ); // End Scaffold
  } // End build

  Widget _buildHome() { // Builds the Home tab content
    final user = FirebaseAuth.instance.currentUser; // Current user (for greeting)

    return Center( // Centre horizontally (good for wide screens)
      child: ConstrainedBox( // Limit the width
        constraints: const BoxConstraints(maxWidth: 700), // Max 700 px wide
        child: ListView( // Scrollable column
          padding: const EdgeInsets.all(24), // Space around content
          children: [
            Row( // Header row: logo, title, logout
              children: [
                const Icon( // App logo icon
                  Icons.confirmation_number_rounded, // Ticket icon
                  color: Color(0xFF3157D5), // Brand blue
                  size: 32, // Icon size
                ), // End Icon
                const SizedBox(width: 10), // Horizontal gap
                const Expanded( // Takes the remaining width
                  child: Text( // App title
                    'QueueLess', // Text
                    style: TextStyle(
                      fontSize: 25, // Size
                      fontWeight: FontWeight.bold, // Bold
                    ), // End style
                  ), // End Text
                ), // End Expanded
                IconButton( // Logout button
                  tooltip: 'Sign out', // Hover/long-press hint
                  onPressed: _logout, // Calls our logout method
                  icon: const Icon(Icons.logout), // Logout icon
                ), // End IconButton
              ], // End Row children
            ), // End Row
            const SizedBox(height: 32), // Vertical gap
            Text( // Greeting
              user?.email == null
                  ? 'Hello, Student 👋' // No email: generic greeting
                  : 'Hello, ${user!.email!.split('@').first} 👋', // Use the part of email before '@'
              style: const TextStyle(
                fontSize: 28, // Size
                fontWeight: FontWeight.bold, // Bold
              ), // End style
            ), // End Text
            const SizedBox(height: 8), // Gap
            const Text('Spend less time waiting and more time doing.'), // Tagline
            const SizedBox(height: 28), // Gap
            AnimatedBuilder( // Rebuilds this part whenever queueManager calls notifyListeners
              animation: queueManager, // The listenable to watch
              builder: (context, child) { // Runs on every change
                QueueToken? token; // Will hold the first active token found
                for (final service in services) { // Check each service
                  final serviceToken = queueManager.tokenFor(service); // User's token for it
                  if (serviceToken != null) { // Found one
                    token = serviceToken; // Save it
                    break; // Stop searching
                  } // End if
                } // End loop

                return Container( // Blue status card
                  padding: const EdgeInsets.all(22), // Inner spacing
                  decoration: BoxDecoration(
                    color: const Color(0xFF3157D5), // Blue background
                    borderRadius: BorderRadius.circular(24), // Rounded corners
                  ), // End decoration
                  child: DefaultTextStyle( // Default text style for children
                    style: const TextStyle(color: Colors.white), // White text
                    child: Column( // Vertical layout
                      crossAxisAlignment: CrossAxisAlignment.start, // Align left
                      children: [
                        const Text('YOUR QUEUE STATUS'), // Card label
                        const SizedBox(height: 12), // Gap
                        if (queueManager.isLoading) // While loading
                          const CircularProgressIndicator(
                            color: Colors.white, // White spinner
                          )
                        else ...[ // Otherwise show token info (... spreads a list)
                          Text(
                            token?.number ?? 'No active token', // Token number or fallback text
                            style: const TextStyle(
                              fontSize: 28, // Big
                              fontWeight: FontWeight.bold, // Bold
                            ), // End style
                          ), // End Text
                          const SizedBox(height: 8), // Gap
                          Text(
                            token == null
                                ? 'Join a service below to get started.' // No token hint
                                : '${token.service.name} • '
                                    '${token.position} people ahead', // Service and people ahead
                          ), // End Text
                          if (token != null) ...[ // Only if a token exists
                            const SizedBox(height: 8), // Gap
                            Text(
                              'Estimated wait: ${token.estimatedWait} min', // Estimated wait
                            ), // End Text
                          ], // End if
                        ], // End else
                        if (queueManager.error != null) ...[ // Show error if any
                          const SizedBox(height: 8), // Gap
                          Text(queueManager.error!), // Error message
                        ], // End if
                      ], // End Column children
                    ), // End Column
                  ), // End DefaultTextStyle
                ); // End Container
              }, // End builder
            ), // End AnimatedBuilder
            const SizedBox(height: 32), // Gap
            const SizedBox(height: 24), // Extra gap
            const Text(
              'NOW SERVING', // Section heading
              style: TextStyle(
                fontSize: 21, // Size
                fontWeight: FontWeight.bold, // Bold
              ), // End style
            ), // End Text
            const SizedBox(height: 12), // Gap
            ...services.map( // Make one card per service
              (service) => Card( // Material card
                child: Padding( // Add padding inside the card
                  padding: const EdgeInsets.symmetric(vertical: 4), // Vertical padding
                  child: ListTile( // Standard row layout
                    leading: CircleAvatar( // Round icon at left
                      backgroundColor: service.color, // Service colour
                      child: Icon(service.icon), // Service icon
                    ), // End CircleAvatar
                    title: Text(service.name), // Service name
                    subtitle: StreamBuilder<
                        DocumentSnapshot<Map<String, dynamic>>>( // Live "currently serving" text
                      stream: queueManager.queueStatus(service), // Listen to the queue document
                      builder: (context, snapshot) { // Runs on each update
                        if (snapshot.hasError) { // Firestore error
                          return const Text('Unable to load serving status'); // Fallback text
                        } // End if
                        final data = snapshot.data?.data(); // Document fields
                        final number = data?['servingNumber'] as String?; // Number being served
                        if (number == null || number.isEmpty) { // Nobody
                          return const Text('Not serving anyone yet'); // Text
                        } // End if
                        return Text('Currently serving: $number'); // Show the number
                      }, // End builder
                    ), // End StreamBuilder

trailing: FutureBuilder<bool>( // Right side of tile: "Call next" button, staff only
  future: _staffFuture, // The staff check started in initState
  builder: (context, staffSnapshot) { // Runs when the future completes
    if (staffSnapshot.data != true) { // Not staff (or not loaded yet)
      return const SizedBox.shrink(); // Show nothing
    } // End if

    return FilledButton.tonal( // Light-coloured button
      onPressed: () async { // On tap
        try { // Catch errors
          await queueManager.callNext(service); // Call next customer

          if (!context.mounted) return; // Make sure screen still exists

          ScaffoldMessenger.of(context).showSnackBar( // Success message
            SnackBar(
              content: Text(
                'Called the next ${service.name} customer.', // Message
              ), // End Text
            ), // End SnackBar
          ); // End showSnackBar
        } catch (e) { // On error
          if (!context.mounted) return; // Screen check

          ScaffoldMessenger.of(context).showSnackBar( // Error message
            SnackBar(
              content: Text('Could not call next customer: $e'), // Message with the error
            ), // End SnackBar
          ); // End showSnackBar
        } // End try/catch
      }, // End onPressed
      child: const Text('Call next'), // Button label
    ); // End FilledButton
  }, // End builder
), // End FutureBuilder

                  ), // End ListTile
                ), // End Padding
              ), // End Card
            ), // End services.map
            const SizedBox(height: 24), // Gap
            const Text(
              'Available services', // Section heading
              style: TextStyle(
                fontSize: 21, // Size
                fontWeight: FontWeight.bold, // Bold
              ), // End style
            ), // End Text
            const SizedBox(height: 18), // Gap
            ...services.map( // One ServiceCard per service
              (service) => Padding(
                padding: const EdgeInsets.only(bottom: 12), // Space below each card
                child: ServiceCard(service: service), // Our custom card widget
              ), // End Padding
            ), // End map
            const SizedBox(height: 12), // Gap
            const Text(
              'Queue data is stored in Firebase Firestore.', // Footer note
              textAlign: TextAlign.center, // Centered
              style: TextStyle(color: Colors.grey, fontSize: 12), // Small grey text
            ), // End Text
          ], // End ListView children
        ), // End ListView
      ), // End ConstrainedBox
    ); // End Center
  } // End _buildHome
} // End _HomeScreenState

// -------------------- SERVICE CARD --------------------

class ServiceCard extends StatelessWidget { // Reusable card for one service
  final QueueService service; // The service to display

  const ServiceCard({super.key, required this.service}); // Constructor

  @override
  Widget build(BuildContext context) { // Builds the card
    return Card( // Material card
      elevation: 0, // No shadow
      color: Colors.white, // White background
      shape: RoundedRectangleBorder( // Rounded border shape
        borderRadius: BorderRadius.circular(18), // Corner radius
        side: const BorderSide(color: Color(0xFFE8ECF4)), // Light grey outline
      ), // End shape
      clipBehavior: Clip.antiAlias, // Clip ripple to rounded corners
      child: InkWell( // Makes the card tappable with ripple
        onTap: () { // On tap
          Navigator.push( // Go to a new screen
            context,
            MaterialPageRoute<void>( // Standard slide transition
              builder: (_) => ServiceDetailsScreen(service: service), // Open details screen
            ), // End route
          ); // End push
        }, // End onTap
        child: Padding( // Inner padding
          padding: const EdgeInsets.all(16), // 16 px all around
          child: Row( // Icon | text | arrow
            children: [
              Container( // Icon box
                padding: const EdgeInsets.all(12), // Padding
                decoration: BoxDecoration(
                  color: service.color, // Service colour
                  borderRadius: BorderRadius.circular(14), // Rounded
                ), // End decoration
                child: Icon(service.icon, size: 28), // Service icon
              ), // End Container
              const SizedBox(width: 14), // Gap
              Expanded( // Text takes remaining width
                child: Column( // Stack texts vertically
                  crossAxisAlignment: CrossAxisAlignment.start, // Align left
                  children: [
                    Text(
                      service.name, // Name
                      style: const TextStyle(
                        fontWeight: FontWeight.bold, // Bold
                        fontSize: 16, // Size
                      ), // End style
                    ), // End Text
                    const SizedBox(height: 5), // Gap
                    Text(
                      service.description, // Description
                      style: const TextStyle(color: Colors.black54), // Soft black
                    ), // End Text
                    const SizedBox(height: 8), // Gap
                    Text(
                      service.wait, // Average wait text
                      style: const TextStyle(
                        color: Color(0xFF3157D5), // Brand blue
                        fontWeight: FontWeight.w600, // Semi-bold
                      ), // End style
                    ), // End Text
                  ], // End Column children
                ), // End Column
              ), // End Expanded
              const Icon(Icons.chevron_right), // Arrow at the right
            ], // End Row children
          ), // End Row
        ), // End Padding
      ), // End InkWell
    ); // End Card
  } // End build
} // End ServiceCard

// -------------------- SERVICE DETAILS --------------------

class ServiceDetailsScreen extends StatelessWidget { // Detail page for one service
  final QueueService service; // The service being shown

  const ServiceDetailsScreen({super.key, required this.service}); // Constructor

  void _showMessage(BuildContext context, String message) { // Helper to show a snackbar
    ScaffoldMessenger.of(context).showSnackBar( // Display it
      SnackBar(content: Text(message)), // With the given text
    ); // End showSnackBar
  } // End _showMessage

  @override
  Widget build(BuildContext context) { // Builds the page
    return Scaffold( // Page structure
      appBar: AppBar(title: Text(service.name)), // Top bar with service name
      body: ListView( // Scrollable content
        padding: const EdgeInsets.all(24), // Padding
        children: [
          CircleAvatar( // Big icon circle
            radius: 38, // Size
            backgroundColor: service.color, // Colour
            child: Icon(service.icon, size: 40), // Icon
          ), // End CircleAvatar
          const SizedBox(height: 24), // Gap
          Text(
            service.name, // Name
            textAlign: TextAlign.center, // Centered
            style: const TextStyle(
              fontSize: 26, // Size
              fontWeight: FontWeight.bold, // Bold
            ), // End style
          ), // End Text
          const SizedBox(height: 12), // Gap
          Text(service.description, textAlign: TextAlign.center), // Description centered
          const SizedBox(height: 28), // Gap
          Card( // Card with waiting time
            child: ListTile(
              leading: const Icon(Icons.schedule), // Clock icon
              title: const Text('Estimated waiting time'), // Title
              subtitle: Text(service.wait), // Average wait
            ), // End ListTile
          ), // End Card
          const SizedBox(height: 24), // Gap
          AnimatedBuilder( // Rebuild when queueManager changes
            animation: queueManager, // Watch the manager
            builder: (context, child) { // Runs on each change
              final token = queueManager.tokenFor(service); // User's token for this service

              if (queueManager.isLoading) { // Still loading
                return const Center(
                  child: CircularProgressIndicator(), // Spinner
                ); // End Center
              } // End if

              if (queueManager.error != null) { // Error exists
                return Text(
                  queueManager.error!, // Show it
                  style: const TextStyle(color: Colors.red), // In red
                ); // End Text
              } // End if

              return Column( // Token info + button
                crossAxisAlignment: CrossAxisAlignment.stretch, // Children fill the width
                children: [
                  if (token != null) ...[ // User already has a token
                    Card( // Token card
                      color: const Color(0xFFE5EBFF), // Light blue
                      child: Padding(
                        padding: const EdgeInsets.all(20), // Padding
                        child: Column(
                          children: [
                            const Text('YOUR TOKEN NUMBER'), // Label
                            const SizedBox(height: 8), // Gap
                            Text(
                              token.number, // Ticket number
                              style: const TextStyle(
                                fontSize: 32, // Big
                                fontWeight: FontWeight.bold, // Bold
                                color: Color(0xFF3157D5), // Brand blue
                              ), // End style
                            ), // End Text
                            Text('${token.position} people ahead'), // People ahead
                            Text('About ${token.estimatedWait} minutes'), // Estimated wait
                          ], // End Column children
                        ), // End Column
                      ), // End Padding
                    ), // End Card
                    const SizedBox(height: 12), // Gap
                    OutlinedButton( // Cancel button
                      onPressed: () async { // On tap
                        try { // Catch errors
                          await queueManager.cancelToken(token); // Cancel in Firestore

                          if (!context.mounted) return; // Screen check
                          _showMessage(context, 'Token cancelled.'); // Success message
                        } catch (e) { // On error
                          if (!context.mounted) return; // Screen check
                          _showMessage(context, 'Could not cancel token: $e'); // Error message
                        } // End try/catch
                      }, // End onPressed
                      child: const Text('Cancel Token'), // Label
                    ), // End OutlinedButton
                  ] else // No token yet
                    FilledButton.icon( // Join button
                      onPressed: () async { // On tap
                        try { // Catch errors
                          final newToken =
                              await queueManager.joinQueue(service); // Create a token

                          if (!context.mounted) return; // Screen check
                          _showMessage(
                            context,
                            'You joined the queue! Token: ${newToken.number}', // Show new number
                          ); // End _showMessage
                        } catch (e) { // On error
                          if (!context.mounted) return; // Screen check
                          _showMessage(context, 'Could not join queue: $e'); // Error message
                        } // End try/catch
                      }, // End onPressed
                      icon: const Icon(Icons.confirmation_number), // Button icon
                      label: const Text('Join Queue'), // Button label
                    ), // End FilledButton
                ], // End Column children
              ); // End Column
            }, // End builder
          ), // End AnimatedBuilder
        ], // End ListView children
      ), // End ListView
    ); // End Scaffold
  } // End build
} // End ServiceDetailsScreen

// -------------------- MY QUEUE --------------------

class MyQueueScreen extends StatelessWidget { // Lists all of the user's active tokens
  const MyQueueScreen({super.key}); // Constructor

  @override
  Widget build(BuildContext context) { // Builds the screen
    return Scaffold( // Page structure
      appBar: AppBar(title: const Text('My Queue')), // Top bar
      body: AnimatedBuilder( // Rebuild on queueManager changes
        animation: queueManager, // Watch the manager
        builder: (context, child) { // Runs on each change
          if (queueManager.isLoading) { // Loading
            return const Center(child: CircularProgressIndicator()); // Spinner
          } // End if

          if (queueManager.error != null) { // Error
            return Center(
              child: Padding(
                padding: const EdgeInsets.all(24), // Padding
                child: Text(
                  queueManager.error!, // Error text
                  textAlign: TextAlign.center, // Centered
                ), // End Text
              ), // End Padding
            ); // End Center
          } // End if

          final tokens = queueManager.tokens; // User's active tokens

          if (tokens.isEmpty) { // None
            return const Center( // Empty-state message
              child: Padding(
                padding: EdgeInsets.all(24), // Padding
                child: Column(
                  mainAxisSize: MainAxisSize.min, // Column only as tall as needed
                  children: [
                    Icon(
                      Icons.confirmation_number_outlined, // Ticket icon
                      size: 64, // Big
                      color: Colors.grey, // Grey
                    ), // End Icon
                    SizedBox(height: 16), // Gap
                    Text(
                      'No active tokens', // Heading
                      style: TextStyle(
                        fontSize: 21, // Size
                        fontWeight: FontWeight.bold, // Bold
                      ), // End style
                    ), // End Text
                    SizedBox(height: 8), // Gap
                    Text('Choose a service on Home to join a queue.'), // Hint
                  ], // End Column children
                ), // End Column
              ), // End Padding
            ); // End Center
          } // End if

          return ListView( // List of tokens
            padding: const EdgeInsets.all(20), // Padding
            children: tokens.map((token) { // Convert each token to a card
              return Card(
                child: ListTile(
                  leading: CircleAvatar(
                    backgroundColor: token.service.color, // Service colour
                    child: Icon(token.service.icon), // Service icon
                  ), // End CircleAvatar
                  title: Text(token.service.name), // Service name
                  subtitle: Text(
                    '${token.number} • ${token.position} people ahead • '
                    '${token.estimatedWait} min', // Number, people ahead, wait
                  ), // End Text
                  trailing: IconButton( // Cancel (X) button
                    tooltip: 'Cancel token', // Hint
                    icon: const Icon(Icons.close), // X icon
                    onPressed: () async { // On tap
                      try { // Catch errors
                        await queueManager.cancelToken(token); // Cancel it
                      } catch (e) { // On error
                        if (!context.mounted) return; // Screen check

                        ScaffoldMessenger.of(context).showSnackBar( // Error message
                          SnackBar(
                            content: Text('Could not cancel token: $e'), // Message
                          ), // End SnackBar
                        ); // End showSnackBar
                      } // End try/catch
                    }, // End onPressed
                  ), // End IconButton
                ), // End ListTile
              ); // End Card
            }).toList(), // Convert the mapped result to a List
          ); // End ListView
        }, // End builder
      ), // End AnimatedBuilder
    ); // End Scaffold
  } // End build
} // End MyQueueScreen


class StaffDashboardScreen extends StatelessWidget { // Screen shown to staff members
  const StaffDashboardScreen({super.key}); // Constructor

  Future<void> _logout(BuildContext context) async { // Staff sign-out
    await FirebaseAuth.instance.signOut(); // Sign out; the auth StreamBuilder shows login screen
  } // End _logout

  void _showMessage(BuildContext context, String message) { // Helper for snackbars
    ScaffoldMessenger.of(context).showSnackBar( // Show message
      SnackBar(
        content: Text(message), // Text
        behavior: SnackBarBehavior.floating, // Floats above the bottom
      ), // End SnackBar
    ); // End showSnackBar
  } // End _showMessage

  Widget _buildServiceCard(
    BuildContext context,
    QueueService service,
  ) { // Builds one management card per service
    return StreamBuilder<QuerySnapshot<Map<String, dynamic>>>( // Live list of waiting tokens
      stream: queueManager.waitingTokens(service), // Listen to waiting tokens
      builder: (context, waitingSnapshot) { // Runs on each update
        final waitingCustomers =
            waitingSnapshot.data?.docs.toList() ?? []; // Waiting docs (empty list if none)

        waitingCustomers.sort((a, b) { // Sort by joining order
          final aSequence = a.data()['sequence'] as int? ?? 0; // A's sequence
          final bSequence = b.data()['sequence'] as int? ?? 0; // B's sequence
          return aSequence.compareTo(bSequence); // Smaller first
        }); // End sort

        return Container( // Outer white card
          margin: const EdgeInsets.only(bottom: 22), // Space below
          padding: const EdgeInsets.all(22), // Inner padding
          decoration: BoxDecoration(
            color: Colors.white, // White background
            borderRadius: BorderRadius.circular(22), // Rounded corners
            border: Border.all(color: const Color(0xFFE8ECF4)), // Light border
            boxShadow: [ // Soft shadow
              BoxShadow(
                color: Colors.black.withValues(alpha: 0.035), // Very light black
                blurRadius: 18, // Blur amount
                offset: const Offset(0, 6), // Shadow moved down
              ), // End BoxShadow
            ], // End boxShadow
          ), // End decoration
          child: Column( // Stack sections vertically
            crossAxisAlignment: CrossAxisAlignment.start, // Align left
            children: [
              // SERVICE HEADER
              Row( // Icon, name, LIVE badge
                children: [
                  Container( // Icon box
                    height: 48, // Height
                    width: 48, // Width
                    decoration: BoxDecoration(
                      color: service.color, // Service colour
                      borderRadius: BorderRadius.circular(15), // Rounded
                    ), // End decoration
                    child: Icon(
                      service.icon, // Icon
                      size: 25, // Size
                      color: const Color(0xFF3157D5), // Brand blue
                    ), // End Icon
                  ), // End Container
                  const SizedBox(width: 14), // Gap
                  Expanded( // Name and description fill the space
                    child: Column(
                      crossAxisAlignment: CrossAxisAlignment.start, // Align left
                      children: [
                        Text(
                          service.name, // Name
                          style: const TextStyle(
                            fontSize: 18, // Size
                            fontWeight: FontWeight.bold, // Bold
                            color: Color(0xFF172033), // Dark navy
                          ), // End style
                        ), // End Text
                        const SizedBox(height: 4), // Gap
                        Text(
                          service.description, // Description
                          style: const TextStyle(
                            fontSize: 12, // Small
                            color: Colors.black54, // Soft black
                          ), // End style
                        ), // End Text
                      ], // End Column children
                    ), // End Column
                  ), // End Expanded
                  Container( // LIVE badge
                    padding: const EdgeInsets.symmetric(
                      horizontal: 12, // Left/right padding
                      vertical: 7, // Top/bottom padding
                    ), // End padding
                    decoration: BoxDecoration(
                      color: const Color(0xFFEAF7EF), // Light green
                      borderRadius: BorderRadius.circular(20), // Pill shape
                    ), // End decoration
                    child: const Row(
                      children: [
                        Icon(
                          Icons.circle, // Dot
                          size: 8, // Tiny
                          color: Colors.green, // Green
                        ), // End Icon
                        SizedBox(width: 6), // Gap
                        Text(
                          'LIVE', // Badge text
                          style: TextStyle(
                            color: Color(0xFF21864A), // Dark green
                            fontWeight: FontWeight.bold, // Bold
                            fontSize: 11, // Small
                          ), // End style
                        ), // End Text
                      ], // End Row children
                    ), // End Row
                  ), // End Container
                ], // End header Row children
              ), // End header Row

              const SizedBox(height: 22), // Gap

              // CURRENTLY SERVING
              StreamBuilder<DocumentSnapshot<Map<String, dynamic>>>( // Live "now serving" box
                stream: queueManager.queueStatus(service), // Listen to queue document
                builder: (context, queueSnapshot) { // Runs on each update
                  final data = queueSnapshot.data?.data(); // Document fields
                  final servingNumber =
                      data?['servingNumber'] as String?; // Number being served

                  final isServing =
                      servingNumber != null && servingNumber.isNotEmpty; // True if someone is being served

                  return Container( // Light blue box
                    width: double.infinity, // Full width
                    padding: const EdgeInsets.all(18), // Padding
                    decoration: BoxDecoration(
                      color: const Color(0xFFF0F5FF), // Very light blue
                      borderRadius: BorderRadius.circular(16), // Rounded
                      border: Border.all(
                        color: const Color(0xFFDCE6FF), // Blue border
                      ), // End border
                    ), // End decoration
                    child: Row(
                      children: [
                        Container( // Small white icon box
                          height: 42, // Height
                          width: 42, // Width
                          decoration: BoxDecoration(
                            color: Colors.white, // White
                            borderRadius: BorderRadius.circular(12), // Rounded
                          ), // End decoration
                          child: const Icon(
                            Icons.campaign_outlined, // Megaphone icon
                            color: Color(0xFF3157D5), // Blue
                          ), // End Icon
                        ), // End Container
                        const SizedBox(width: 13), // Gap
                        Expanded( // Text area
                          child: Column(
                            crossAxisAlignment: CrossAxisAlignment.start, // Align left
                            children: [
                              const Text(
                                'NOW SERVING', // Label
                                style: TextStyle(
                                  fontSize: 11, // Small
                                  fontWeight: FontWeight.bold, // Bold
                                  color: Color(0xFF3157D5), // Blue
                                  letterSpacing: 1, // Spread letters
                                ), // End style
                              ), // End Text
                              const SizedBox(height: 5), // Gap
                              Text(
                                queueSnapshot.hasError
                                    ? 'Unable to load' // Error case
                                    : isServing
                                        ? servingNumber // Show the number
                                        : 'Nobody yet', // Nobody being served
                                style: const TextStyle(
                                  fontSize: 23, // Big
                                  fontWeight: FontWeight.bold, // Bold
                                  color: Color(0xFF172033), // Dark navy
                                ), // End style
                              ), // End Text
                            ], // End Column children
                          ), // End Column
                        ), // End Expanded
                        if (isServing) // Only when someone is being served
                          Container( // "IN SERVICE" badge
                            padding: const EdgeInsets.symmetric(
                              horizontal: 10, // Left/right
                              vertical: 6, // Top/bottom
                            ), // End padding
                            decoration: BoxDecoration(
                              color: const Color(0xFFEAF7EF), // Light green
                              borderRadius: BorderRadius.circular(20), // Pill shape
                            ), // End decoration
                            child: const Text(
                              'IN SERVICE', // Badge text
                              style: TextStyle(
                                color: Color(0xFF21864A), // Dark green
                                fontSize: 10, // Tiny
                                fontWeight: FontWeight.bold, // Bold
                              ), // End style
                            ), // End Text
                          ), // End Container
                      ], // End Row children
                    ), // End Row
                  ); // End Container
                }, // End builder
              ), // End StreamBuilder

              const SizedBox(height: 22), // Gap

              // WAITING CUSTOMERS HEADER
              Row( // Title and count badge
                children: [
                  const Expanded( // Title takes the space
                    child: Text(
                      'Waiting customers', // Title
                      style: TextStyle(
                        fontSize: 16, // Size
                        fontWeight: FontWeight.bold, // Bold
                        color: Color(0xFF172033), // Dark navy
                      ), // End style
                    ), // End Text
                  ), // End Expanded
                  Container( // Count badge
                    padding: const EdgeInsets.symmetric(
                      horizontal: 13, // Left/right
                      vertical: 7, // Top/bottom
                    ), // End padding
                    decoration: BoxDecoration(
                      color: const Color(0xFFF0F2F7), // Light grey
                      borderRadius: BorderRadius.circular(20), // Pill
                    ), // End decoration
                    child: Text(
                      waitingSnapshot.hasError
                          ? 'Error' // On error
                          : '${waitingCustomers.length} waiting', // Count of waiting
                      style: const TextStyle(
                        fontSize: 12, // Small
                        fontWeight: FontWeight.w600, // Semi-bold
                        color: Color(0xFF475467), // Grey
                      ), // End style
                    ), // End Text
                  ), // End Container
                ], // End Row children
              ), // End Row

              const SizedBox(height: 12), // Gap

              // WAITING CUSTOMER LIST
              if (waitingSnapshot.hasError) // Case 1: error
                const Padding(
                  padding: EdgeInsets.all(16), // Padding
                  child: Text(
                    'Unable to load waiting customers.', // Message
                    style: TextStyle(color: Colors.red), // Red
                  ), // End Text
                )
              else if (!waitingSnapshot.hasData) // Case 2: still loading
                const Padding(
                  padding: EdgeInsets.all(18), // Padding
                  child: Center(
                    child: CircularProgressIndicator(), // Spinner
                  ), // End Center
                )
              else if (waitingCustomers.isEmpty) // Case 3: nobody waiting
                Container(
                  width: double.infinity, // Full width
                  padding: const EdgeInsets.all(22), // Padding
                  decoration: BoxDecoration(
                    color: const Color(0xFFF8F9FC), // Very light grey
                    borderRadius: BorderRadius.circular(14), // Rounded
                  ), // End decoration
                  child: const Column(
                    children: [
                      Icon(
                        Icons.check_circle_outline, // Tick icon
                        size: 30, // Size
                        color: Colors.green, // Green
                      ), // End Icon
                      SizedBox(height: 8), // Gap
                      Text(
                        'No customers are waiting', // Message
                        style: TextStyle(
                          color: Colors.black54, // Soft black
                          fontSize: 13, // Small
                        ), // End style
                      ), // End Text
                    ], // End Column children
                  ), // End Column
                )
              else // Case 4: show the list
                Column(
                  children: [
                    for (int i = 0;
                        i < waitingCustomers.length;
                        i++) // Loop over every waiting customer (i = position)
                      Container( // One row per customer
                        margin: const EdgeInsets.only(bottom: 8), // Space below
                        padding: const EdgeInsets.symmetric(
                          horizontal: 13, // Left/right
                          vertical: 12, // Top/bottom
                        ), // End padding
                        decoration: BoxDecoration(
                          color: i == 0
                              ? const Color(0xFFFFF8E8) // First in line: light yellow
                              : const Color(0xFFF8F9FC), // Others: light grey
                          borderRadius: BorderRadius.circular(13), // Rounded
                          border: Border.all(
                            color: i == 0
                                ? const Color(0xFFFFE4A8) // Yellow border for first
                                : const Color(0xFFF0F1F5), // Grey border for others
                          ), // End border
                        ), // End decoration
                        child: Row(
                          children: [
                            CircleAvatar( // Numbered circle
                              radius: 16, // Size
                              backgroundColor: i == 0
                                  ? const Color(0xFFFFE4A8) // Yellow for first
                                  : const Color(0xFFE8ECF4), // Grey for others
                              child: Text(
                                '${i + 1}', // 1-based position
                                style: const TextStyle(
                                  fontSize: 12, // Small
                                  fontWeight: FontWeight.bold, // Bold
                                  color: Color(0xFF344054), // Dark grey
                                ), // End style
                              ), // End Text
                            ), // End CircleAvatar
                            const SizedBox(width: 12), // Gap
                            Expanded( // Token number takes the space
                              child: Text(
                                waitingCustomers[i]
                                        .data()['number']
                                        ?.toString() ??
                                    'Unknown token', // Token number or fallback
                                style: const TextStyle(
                                  fontWeight: FontWeight.bold, // Bold
                                  fontSize: 14, // Size
                                  color: Color(0xFF172033), // Dark navy
                                ), // End style
                              ), // End Text
                            ), // End Expanded
                            if (i == 0) // First customer
                              const Text(
                                'NEXT', // Label
                                style: TextStyle(
                                  fontSize: 10, // Tiny
                                  fontWeight: FontWeight.bold, // Bold
                                  color: Color(0xFFB7791F), // Amber
                                ), // End style
                              )
                            else // Everyone else
                              Text(
                                '$i ahead', // People ahead of them
                                style: const TextStyle(
                                  fontSize: 11, // Small
                                  color: Colors.black54, // Soft black
                                ), // End style
                              ), // End Text
                          ], // End Row children
                        ), // End Row
                      ), // End Container
                  ], // End Column children
                ), // End Column

              const SizedBox(height: 18), // Gap

              // COMPLETE SERVICE BUTTON
              StreamBuilder<DocumentSnapshot<Map<String, dynamic>>>( // Only show when someone is being served
                stream: queueManager.queueStatus(service), // Live queue document
                builder: (context, snapshot) { // Runs on each update
                  final data = snapshot.data?.data(); // Fields
                  final servingNumber =
                      data?['servingNumber'] as String?; // Number being served

                  if (servingNumber == null || servingNumber.isEmpty) { // Nobody being served
                    return const SizedBox.shrink(); // Hide the button
                  } // End if

                  return Padding(
                    padding: const EdgeInsets.only(bottom: 10), // Space below
                    child: SizedBox(
                      width: double.infinity, // Full width
                      height: 48, // Height
                      child: OutlinedButton.icon( // Outlined button with icon
                        onPressed: () async { // On tap
                          try { // Catch errors
                            await queueManager.completeCurrentService(
                              service,
                            ); // Mark current customer completed

                            if (!context.mounted) return; // Screen check

                            _showMessage(
                              context,
                              '$servingNumber completed successfully.', // Success message
                            ); // End _showMessage
                          } catch (e) { // On error
                            if (!context.mounted) return; // Screen check
                            _showMessage(
                              context,
                              'Could not complete customer: $e', // Error message
                            ); // End _showMessage
                          } // End try/catch
                        }, // End onPressed
                        icon: const Icon(Icons.check_circle_outline), // Tick icon
                        label: const Text(
                          'Complete service', // Label
                          style: TextStyle(fontWeight: FontWeight.w600), // Semi-bold
                        ), // End label
                        style: OutlinedButton.styleFrom(
                          foregroundColor: const Color(0xFF3157D5), // Blue text/icon
                          side: const BorderSide(
                            color: Color(0xFF3157D5), // Blue border
                          ), // End side
                          shape: RoundedRectangleBorder(
                            borderRadius: BorderRadius.circular(12), // Rounded
                          ), // End shape
                        ), // End style
                      ), // End OutlinedButton
                    ), // End SizedBox
                  ); // End Padding
                }, // End builder
              ), // End StreamBuilder

              // CALL NEXT BUTTON
              SizedBox(
                width: double.infinity, // Full width
                height: 50, // Height
                child: FilledButton.icon( // Main action button
                  onPressed: waitingSnapshot.hasError ||
                          !waitingSnapshot.hasData ||
                          waitingCustomers.isEmpty
                      ? null // Disabled if error, no data, or nobody waiting
                      : () async { // Otherwise enabled
                          try { // Catch errors
                            await queueManager.callNext(service); // Call next customer

                            if (!context.mounted) return; // Screen check

                            _showMessage(
                              context,
                              'Called next ${service.name} customer.', // Success message
                            ); // End _showMessage
                          } catch (e) { // On error
                            if (!context.mounted) return; // Screen check

                            _showMessage(
                              context,
                              'Could not call next customer: $e', // Error message
                            ); // End _showMessage
                          } // End try/catch
                        }, // End onPressed
                  icon: const Icon(Icons.campaign_outlined), // Megaphone icon
                  label: const Text(
                    'Call next customer', // Label
                    style: TextStyle(
                      fontWeight: FontWeight.bold, // Bold
                      fontSize: 14, // Size
                    ), // End style
                  ), // End label
                  style: FilledButton.styleFrom(
                    backgroundColor: const Color(0xFF3157D5), // Blue when enabled
                    disabledBackgroundColor: const Color(0xFFE5E7EB), // Grey when disabled
                    foregroundColor: Colors.white, // White text
                    shape: RoundedRectangleBorder(
                      borderRadius: BorderRadius.circular(12), // Rounded
                    ), // End shape
                  ), // End style
                ), // End FilledButton
              ), // End SizedBox
            ], // End card Column children
          ), // End card Column
        ); // End Container
      }, // End waiting builder
    ); // End StreamBuilder
  } // End _buildServiceCard

  @override
  Widget build(BuildContext context) { // Builds the whole staff dashboard
    return Scaffold( // Page structure
      backgroundColor: const Color(0xFFF5F7FC), // Light page background
      appBar: AppBar( // Top bar
        backgroundColor: Colors.white, // White
        elevation: 0, // No shadow
        scrolledUnderElevation: 0, // No colour change on scroll
        title: const Row( // Logo + title
          children: [
            Icon(
              Icons.confirmation_number_rounded, // Ticket icon
              color: Color(0xFF3157D5), // Blue
            ), // End Icon
            SizedBox(width: 10), // Gap
            Text(
              'QueueLess Staff', // Title
              style: TextStyle(
                fontWeight: FontWeight.bold, // Bold
                color: Color(0xFF172033), // Dark navy
              ), // End style
            ), // End Text
          ], // End Row children
        ), // End title
        actions: [ // Buttons on the right of the app bar
          IconButton(
            tooltip: 'Sign out', // Hint
            onPressed: () => _logout(context), // Logs out
            icon: const Icon(
              Icons.logout_rounded, // Logout icon
              color: Color(0xFF475467), // Grey
            ), // End Icon
          ), // End IconButton
          const SizedBox(width: 10), // Right gap
        ], // End actions
      ), // End AppBar
      body: Center( // Centre the content
        child: ConstrainedBox( // Limit width
          constraints: const BoxConstraints(maxWidth: 850), // Max 850 px
          child: ListView( // Scrollable content
            padding: const EdgeInsets.all(24), // Padding
            children: [
              // DASHBOARD HEADER
              Container( // Blue gradient banner
                padding: const EdgeInsets.all(25), // Padding
                decoration: BoxDecoration(
                  gradient: const LinearGradient( // Colour fade
                    colors: [
                      Color(0xFF3157D5), // Start colour
                      Color(0xFF193A9B), // End colour (darker)
                    ], // End colors
                    begin: Alignment.topLeft, // Gradient starts top-left
                    end: Alignment.bottomRight, // Ends bottom-right
                  ), // End gradient
                  borderRadius: BorderRadius.circular(22), // Rounded
                ), // End decoration
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start, // Align left
                  children: [
                    const Text(
                      'OPERATIONS OVERVIEW', // Small label
                      style: TextStyle(
                        color: Colors.white70, // Semi-transparent white
                        fontSize: 11, // Small
                        letterSpacing: 1.5, // Spread letters
                        fontWeight: FontWeight.bold, // Bold
                      ), // End style
                    ), // End Text
                    const SizedBox(height: 12), // Gap
                    const Text(
                      'Staff Dashboard', // Main title
                      style: TextStyle(
                        color: Colors.white, // White
                        fontSize: 27, // Big
                        fontWeight: FontWeight.bold, // Bold
                      ), // End style
                    ), // End Text
                    const SizedBox(height: 8), // Gap
                    const Text(
                      'Manage customers, monitor queues and keep '
                      'your service desks running smoothly.', // Description
                      style: TextStyle(
                        color: Colors.white70, // Semi-transparent white
                        fontSize: 13, // Size
                        height: 1.5, // Line spacing
                      ), // End style
                    ), // End Text
                    const SizedBox(height: 20), // Gap
                    Wrap( // Tags that wrap onto a new line if needed
                      spacing: 10, // Horizontal gap
                      runSpacing: 10, // Vertical gap
                      children: [
                        _headerTag(
                          Icons.circle, // Dot icon
                          'Live queue updates', // Tag text
                        ), // End tag 1
                        _headerTag(
                          Icons.business_outlined, // Building icon
                          '3 service desks', // Tag text
                        ), // End tag 2
                      ], // End Wrap children
                    ), // End Wrap
                  ], // End Column children
                ), // End Column
              ), // End banner Container

              const SizedBox(height: 30), // Gap

              const Row( // Section title row
                children: [
                  Text(
                    'Service management', // Title
                    style: TextStyle(
                      fontSize: 21, // Size
                      fontWeight: FontWeight.bold, // Bold
                      color: Color(0xFF172033), // Dark navy
                    ), // End style
                  ), // End Text
                ], // End Row children
              ), // End Row
              const SizedBox(height: 6), // Gap
              const Text(
                'Monitor and manage each department below.', // Subtitle
                style: TextStyle(
                  fontSize: 13, // Size
                  color: Colors.black54, // Soft black
                ), // End style
              ), // End Text

              const SizedBox(height: 20), // Gap

              ...services.map( // Build a management card for each service
                (service) => _buildServiceCard(context, service), // Uses the method above
              ), // End map

              const SizedBox(height: 5), // Gap

              const Center(
                child: Text(
                  'QueueLess • Staff Management System', // Footer
                  style: TextStyle(
                    fontSize: 11, // Tiny
                    color: Colors.black45, // Faint black
                  ), // End style
                ), // End Text
              ), // End Center

              const SizedBox(height: 20), // Bottom gap
            ], // End ListView children
          ), // End ListView
        ), // End ConstrainedBox
      ), // End Center
    ); // End Scaffold
  } // End build

  Widget _headerTag(IconData icon, String label) { // Builds a small pill tag for the banner
    return Container( // Pill background
      padding: const EdgeInsets.symmetric(
        horizontal: 12, // Left/right
        vertical: 9, // Top/bottom
      ), // End padding
      decoration: BoxDecoration(
        color: Colors.white.withValues(alpha: 0.15), // Translucent white
        borderRadius: BorderRadius.circular(20), // Pill shape
      ), // End decoration
      child: Row(
        mainAxisSize: MainAxisSize.min, // Row only as wide as its content
        children: [
          Icon(icon, size: 13, color: Colors.white), // Tag icon
          const SizedBox(width: 7), // Gap
          Text(
            label, // Tag text
            style: const TextStyle(
              color: Colors.white, // White
              fontSize: 11, // Small
              fontWeight: FontWeight.w600, // Semi-bold
            ), // End style
          ), // End Text
        ], // End Row children
      ), // End Row
    ); // End Container
  } // End _headerTag
} // End StaffDashboardScreen