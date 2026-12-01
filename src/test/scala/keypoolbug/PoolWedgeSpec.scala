package keypoolbug

import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeoutException
import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.Resource
import cats.effect.syntax.all.*
import cats.effect.testkit.TestControl
import cats.syntax.all.*
import com.comcast.ip4s.*
import munit.CatsEffectSuite
import org.http4s.HttpRoutes
import org.http4s.Method
import org.http4s.Request
import org.http4s.client.Client
import org.http4s.dsl.io.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import org.typelevel.keypool.KeyPool
import org.typelevel.keypool.Reusable

/**
 * Reproduces a pool wedge: a call cancelled while it waits for a slot can lose the slot for good,
 * and once every slot is lost each later call waits out its whole timeout. keypool before 0.4.12
 * has this bug (https://github.com/typelevel/keypool/pull/706). http4s-ember-client 0.23.38 pulls
 * in keypool 0.4.11, and 0.23.39 pulls in 0.4.12.
 *
 * "Queue" means more callers than slots, so some wait for a slot. "Cancel" means a caller's timeout
 * fires. A wedge needs both, so each control keeps one of them out and passes on both versions. A
 * failing main test is therefore not a flaw in the probe or in the setup. The last two columns are
 * the keypool version.
 *
 * {{{
 * test                                                           queue cancel 0.4.11 0.4.12
 * keypool version on the classpath (prints only)                -     -      passes  passes
 * pool keeps its slots when queued callers time out as one frees yes   yes    fails   passes
 * default-sized pool keeps its slots when cancelled callers queue yes  yes    fails   passes
 * control: default-sized pool keeps its slots when none queue    no    yes    passes  passes
 * client recovers after a burst larger than the pool times out   yes   yes    fails   passes
 * control: client recovers after a burst that never times out    yes   no     passes  passes
 * control: client recovers after timeouts when none queue        no    yes    passes  passes
 * }}}
 *
 * The pool test in virtual time (keypool's own regression scenario) has no real clock, so it needs
 * no sleeps and is fast, and it is the strongest regression guard. It is still a loop: TestControl
 * randomises fiber scheduling, so a round can pass by luck. The other pool and client tests are real
 * time stress loops. For all of them a pass means no wedge in the rounds run, not that none can
 * happen. On 0.4.11 the failures show up within a few rounds (the virtual-time test in round 1 to
 * 5, the client test in round 2 to 3), and within about 150 for the default-sized pool.
 */
class PoolWedgeSpec extends CatsEffectSuite {

  override def munitIOTimeout: Duration = 5.minutes

  def jarOf(clazz: Class[?]): String =
    Option(clazz.getProtectionDomain.getCodeSource)
      .fold("unknown")(_.getLocation.toString)

  // Prints the jars the other tests run against, so a stale classpath (an http4s downgrade, a pin,
  // or an sbt that was not reloaded) is visible in the output. It asserts nothing.
  test("keypool version on the classpath") {
    IO {
      println(s"keypool jar: ${jarOf(classOf[KeyPool[?, ?, ?]])}")
      println(s"ember client jar: ${jarOf(classOf[EmberClientBuilder[?]])}")
    }
  }

  // The first failed probe. `Wedged`: it failed again after `recheckAfter` with no load, so the
  // slots are gone for good. `Transient`: it passed on retry, which is not a wedge.
  enum ProbeFailure {
    case Transient(round: Int)
    case Wedged(round: Int)
  }

  val recheckAfter = 5.seconds

  // Runs rounds of load, probing after each, until a probe fails, then probes again after
  // `recheckAfter`. None when every probe passed.
  def untilProbeFails(
    rounds: Int
  )(load: IO[Unit], probeOk: IO[Boolean]): IO[Option[ProbeFailure]] = {

    def loop(n: Int): IO[Option[ProbeFailure]] = n match {
      case n if n > rounds => None.pure
      case _ =>
        load *> probeOk.flatMap {
          case true => loop(n + 1)
          case false =>
            IO.sleep(recheckAfter) *> probeOk
              .map {
                case true  => ProbeFailure.Transient(n)
                case false => ProbeFailure.Wedged(n)
              }
              .map(_.some)
        }
    }

    loop(1)
  }

  // Every test asks the same thing: no wedge. A failure reads "[None] | [Some(Wedged(n))]".
  def assertNoWedge(failureMaybe: Option[ProbeFailure]): Unit =
    assertEquals(
      failureMaybe.collect { case wedged: ProbeFailure.Wedged => wedged },
      none[ProbeFailure.Wedged]
    )

  val key = "any-key"

  // The pool with the settings Ember builds it with (a total limit, no reuse), without HTTP: only
  // the slot count is under test.
  def testPool(slots: Int): Resource[IO, KeyPool[IO, String, Unit]] =
    KeyPool.Builder
      .apply[IO, String, Unit](_ => Resource.unit)
      .withDefaultReuseState(Reusable.DontReuse)
      .withMaxTotal(slots)
      .build

  // keypool's own regression scenario for its 0.4.12 fix: one slot, a holder that releases at 1 s,
  // and 8 callers whose timeouts fire at 999 ms. It checks the fix by behaviour, as the version
  // version print shows by version.
  def keypoolScenarioRounds(rounds: Int): IO[Option[ProbeFailure]] = {

    val oneRound: IO[Boolean] =
      testPool(slots = 1).use { pool =>
        for {
          holder <- pool.take(key).use(_ => IO.sleep(1.second)).start
          _      <- IO.sleep(1.milli)
          _ <- List
            .range(0, 8)
            .parTraverse_(_ => pool.take(key).use_.timeout(999.millis).attempt)
          _       <- holder.join
          outcome <- pool.take(key).use_.timeout(1.minute).attempt
        } yield outcome.isRight
      }

    def loop(n: Int): IO[Option[ProbeFailure]] = n match {
      case n if n > rounds => none.pure
      case _ =>
        TestControl
          .executeEmbed(oneRound)
          .flatMap {
            case true  => loop(n + 1)
            case false => ProbeFailure.Wedged(n).some.pure
          }
    }

    loop(1)
  }

  test("pool keeps its slots when queued callers time out as one frees") {
    keypoolScenarioRounds(rounds = 100).map(assertNoWedge)
  }

  // Ember's default pool size, and a typical number of calls in flight below it, so none waits.
  val defaultPoolSize = 100
  val inFlight        = 65

  // Taking every slot at once succeeds only if none was lost. With one lost, the last take waits
  // for ever.
  def allSlotsFree(pool: KeyPool[IO, String, Unit], slots: Int): IO[Boolean] =
    List
      .fill(slots)(pool.take(key))
      .sequence
      .use(_ => IO.unit)
      .timeout(1.second)
      .attempt
      .map(_.isRight)

  def randomMicros(bound: Int): IO[FiniteDuration] =
    IO(ThreadLocalRandom.current().nextInt(bound).micros)

  // `callers` callers make a round, `concurrency` at a time. Each holds a slot for a random time
  // and is cancelled after another, so cancellations land while slots are released to waiters.
  def poolRounds(callers: Int, concurrency: Int, rounds: Int): IO[Option[ProbeFailure]] =
    testPool(defaultPoolSize)
      .use { pool =>

        val caller = for {
          hold   <- randomMicros(1500)
          cancel <- randomMicros(1500)
          _      <- pool.take(key).use(_ => IO.sleep(hold)).timeout(cancel).attempt
        } yield ()

        val storm = List
          .range(0, callers)
          .parTraverseN(concurrency)(_ => caller)
          .void

        untilProbeFails(rounds)(storm, allSlotsFree(pool, defaultPoolSize))
      }

  test("default-sized pool keeps its slots when cancelled callers queue") {
    poolRounds(callers = 300, concurrency = 150, rounds = 3000).map(assertNoWedge)
  }

  test("control: default-sized pool keeps its slots when none queue") {
    poolRounds(callers = 300, concurrency = inFlight, rounds = 3000).map(assertNoWedge)
  }

  // Few slots, so a burst larger than the pool makes callers wait.
  val smallPool = 2

  // A timeout around a call, as an application would add one: it cancels a call that is still
  // waiting for a pool slot (or for the response) when the timeout fires.
  def withTimeout(timeout: FiniteDuration)(client: Client[IO]): Client[IO] =
    Client[IO] { request =>
      Resource
        .makeFull[IO, (org.http4s.Response[IO], IO[Unit])] { poll =>
          poll(client.run(request).allocated.timeout(timeout))
        } { case (_, release) => release }
        .map { case (response, _) => response }
    }

  // A real Ember client with a timeout around it, against a local server whose delays are random up
  // to `maxDelayMillis`, `concurrency` calls at a time. The probe: after the load stops, a call to
  // a healthy server succeeds.
  def callRounds(
    timeout: FiniteDuration,
    maxDelayMillis: Int,
    concurrency: Int,
    rounds: Int
  ): IO[Option[ProbeFailure]] = {

    val routes = HttpRoutes.of[IO] {
      case GET -> Root / "slow" / IntVar(millis) => IO.sleep(millis.millis) *> Ok()
      case GET -> Root / "fast"                  => Ok()
    }

    val infraR = for {
      server <- EmberServerBuilder
        .default[IO]
        .withHost(host"127.0.0.1")
        .withPort(port"0")
        .withHttpApp(routes.orNotFound)
        .build
      client <- EmberClientBuilder
        .default[IO]
        .withMaxTotal(smallPool)
        .withTimeout(timeout + 1.second)
        .build
        .map(withTimeout(timeout))
    } yield (server, client)

    infraR.use { (server, client) =>

      def get(path: String, millis: Option[Int]): IO[Either[Throwable, Unit]] = {
        val uri = millis.fold(server.baseUri / path)(ms => server.baseUri / path / ms.toString)
        client
          .run(Request[IO](Method.GET, uri))
          .use(_.body.compile.drain)
          .attempt
      }

      val burst = List
        .range(0, 40)
        .parTraverseN(concurrency) { _ =>
          IO(ThreadLocalRandom.current().nextInt(0, maxDelayMillis + 1))
            .flatMap(ms => get("slow", ms.some))
        }
        .void

      // A wedged pool fails every call with the timeout and keeps failing. The second try after a
      // pause rules out a call that only lost a race with the burst's last stragglers.
      val probe: IO[Boolean] = get("fast", None).flatMap {
        case Left(_: TimeoutException) =>
          IO.sleep(500.millis) *> get("fast", None).map(_.isRight)
        case other => other.isRight.pure
      }

      untilProbeFails(rounds)(burst, probe)
    }
  }

  test("client recovers after a burst larger than the pool times out") {
    callRounds(timeout = 100.millis, maxDelayMillis = 150, concurrency = 40, rounds = 60)
      .map(assertNoWedge)
  }

  test("control: client recovers after a burst that never times out") {
    callRounds(timeout = 10.seconds, maxDelayMillis = 10, concurrency = 40, rounds = 30)
      .map(assertNoWedge)
  }

  test("control: client recovers after timeouts when none queue") {
    callRounds(timeout = 100.millis, maxDelayMillis = 150, concurrency = smallPool, rounds = 15)
      .map(assertNoWedge)
  }
}
