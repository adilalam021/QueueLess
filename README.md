# QueueLess

QueueLess is a Flutter app for joining a service queue and tracking your turn remotely. Customers take a numbered token and see how many people are ahead. Staff call the next customer and mark the service complete. Both views update through Cloud Firestore.

[Open QueueLess on Firebase Hosting](https://queueless-2e61b.web.app/) · [Queue logic and screens](lib/main.dart) · [Sign-in flow](lib/auth_screen.dart)

## Screenshots

**Staff dashboard** · Token **CO-031** is next in the College Office queue. Staff can call the customer from this screen.

![Staff dashboard showing one waiting customer and the Call next customer button](screenshots/staff-dashboard.webp)

| Home dashboard | Live token tracking |
| --- | --- |
| [![Customer dashboard showing CO-031 and available services](screenshots/home-dashboard.webp)](screenshots/home-dashboard.webp) | [![College Office token CO-031 with zero people ahead and a Cancel Token button](screenshots/live-token-tracking.webp)](screenshots/live-token-tracking.webp) |
| Check the active token and browse services. | See how many people are ahead or cancel the token. |

## How it works

The app has three service queues: **College Office**, **Clinic**, and **Service Centre**. Each has its own token sequence.

| Customer | Staff |
| --- | --- |
| Choose a service and select **Join Queue**. | Open the staff dashboard and select the same service. |
| Check **My Queue** for the token number, position, and estimated wait. | Select **Call next** to move the first waiting token into service. |
| Cancel a token while it is still waiting. | Select **Complete service** before calling another customer. |

The app estimates five minutes per person ahead. Two people ahead means an estimated ten-minute wait. Actual service times can vary.

## Architecture

The Flutter client uses Firebase Authentication for email/password sign-in. A Dart class called `QueueManager` listens to Firestore snapshots and updates the customer and staff screens as queue data changes.

| Firestore path | Purpose |
| --- | --- |
| `queues/{serviceId}` | Tracks the customer currently being served. |
| `queues/{serviceId}/_internal/counter` | Holds the next token number for that service. |
| `queues/{serviceId}/tokens/{tokenId}` | Stores each token's owner, sequence, and status. |
| `staff/{uid}` | Identifies staff accounts with the Boolean field `enabled`. |

When a customer joins, a Firestore transaction reads the counter, increments it, and creates the token in one operation. This keeps simultaneous requests from receiving the same sequence number. Staff actions also check the latest queue state inside a transaction before committing changes.

## Run locally in Chrome

Use Flutter with Dart compatible with `^3.13.2`, Chrome, the Firebase CLI, and the FlutterFire CLI. See [Firebase's Flutter setup guide](https://firebase.google.com/docs/flutter/setup) for installation instructions.

```sh
git clone https://github.com/adilalam021/QueueLess.git
cd QueueLess
flutter pub get
```

1. Create a Firebase project for development. Enable **Email/Password** in Authentication and create a Cloud Firestore database.
2. Replace the bundled Firebase configuration with your own. Run the following commands, select your development project, and confirm regeneration of `lib/firebase_options.dart`.

   ```sh
   firebase login
   flutterfire configure --platforms=web
   ```

3. Configure [Firestore Security Rules](https://firebase.google.com/docs/firestore/security/get-started) for the paths above. The app reads waiting tokens across customers. Review which fields those reads expose, restrict cancellation to the token owner, and reserve staff actions and role changes for authorized users. The UI's staff check alone cannot enforce database permissions.
4. Run `flutter run -d chrome`.

## Test the queue with two sessions

Use separate browser profiles so the customer and staff sign-ins stay independent.

1. Create two test accounts in your development project. For the staff account, copy its Authentication UID and create a Firestore document at `staff/{uid}` with `enabled` set to Boolean `true`. Sign in again as staff.
2. In the customer session, join **Clinic**. Check that the new token appears in the staff view.
3. In the staff session, call the next customer. Check that the same token moves from `waiting` to `serving`, then complete the service and verify its status is `completed`.
4. Join again as the customer and cancel the waiting token. Verify that it leaves the staff waiting list.
