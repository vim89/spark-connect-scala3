/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.connect.client

import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.{blocking, Await, ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._

import io.grpc.{ServerBuilder, Status}
import io.grpc.stub.StreamObserver

import org.apache.spark.connect.proto

class ServerRestartSuite extends munit.FunSuite {

  /**
   * Runs the first plan it gets, then restarts before replying: it forgets the operation and gets a
   * new server-side session id. Like Spark, it refuses a request that carries the old id.
   *
   * @param restarts
   *   whether to restart at all, or to answer every plan.
   * @param sendsSessionId
   *   whether responses carry the server-side session id. Servers older than Spark 4.0 do not.
   */
  private class RestartingServer(restarts: Boolean = true, sendsSessionId: Boolean = true)
      extends proto.SparkConnectServiceGrpc.SparkConnectService {
    val runs = new AtomicInteger()
    val analyzeCalls = new AtomicInteger()
    val observed = new CopyOnWriteArrayList[Option[String]]()
    @volatile private var serverSession = "before"
    private def sentSession = if (sendsSessionId) serverSession else ""

    override def executePlan(
        r: proto.ExecutePlanRequest,
        out: StreamObserver[proto.ExecutePlanResponse]
    ): Unit = {
      observed.add(r.clientObservedServerSideSessionId)
      if (r.clientObservedServerSideSessionId.exists(_ != serverSession)) {
        fail(out, "INVALID_HANDLE.SESSION_CHANGED")
      } else if (runs.incrementAndGet() == 1 && restarts) {
        serverSession = "after"
        out.onError(Status.UNAVAILABLE.asRuntimeException())
      } else {
        out.onNext(
          proto.ExecutePlanResponse(
            sessionId = r.sessionId,
            serverSideSessionId = sentSession,
            responseId = "1",
            responseType = proto.ExecutePlanResponse.ResponseType
              .ResultComplete(proto.ExecutePlanResponse.ResultComplete())
          )
        )
        out.onCompleted()
      }
    }

    override def reattachExecute(
        r: proto.ReattachExecuteRequest,
        out: StreamObserver[proto.ExecutePlanResponse]
    ): Unit = fail(out, "INVALID_HANDLE.SESSION_NOT_FOUND")

    override def analyzePlan(r: proto.AnalyzePlanRequest): Future[proto.AnalyzePlanResponse] = {
      analyzeCalls.incrementAndGet()
      Future.successful(
        proto.AnalyzePlanResponse(sessionId = r.sessionId, serverSideSessionId = sentSession)
      )
    }

    override def releaseExecute(r: proto.ReleaseExecuteRequest) =
      Future.successful(proto.ReleaseExecuteResponse())

    private def fail(out: StreamObserver[proto.ExecutePlanResponse], error: String): Unit =
      out.onError(Status.INTERNAL.withDescription(s"[$error] test").asRuntimeException())

    // Not used by these tests.
    override def config(r: proto.ConfigRequest) = unused
    override def addArtifacts(out: StreamObserver[proto.AddArtifactsResponse]) =
      throw new UnsupportedOperationException
    override def artifactStatus(r: proto.ArtifactStatusesRequest) = unused
    override def interrupt(r: proto.InterruptRequest) = unused
    override def releaseSession(r: proto.ReleaseSessionRequest) = unused
    override def fetchErrorDetails(r: proto.FetchErrorDetailsRequest) = unused
    override def cloneSession(r: proto.CloneSessionRequest) = unused
    override def getStatus(r: proto.GetStatusRequest) = unused
    private def unused = Future.failed(Status.UNIMPLEMENTED.asRuntimeException())
  }

  private def withClient(
      service: RestartingServer
  )(f: (RestartingServer, SparkConnectClient) => Unit): Unit = {
    val server = ServerBuilder
      .forPort(0)
      .addService(proto.SparkConnectServiceGrpc.bindService(service, ExecutionContext.global))
      .build()
      .start()
    val policy =
      RetryPolicy(maxRetries = Some(5), initialBackoff = FiniteDuration(1, "ms"), name = "test")
    val client = SparkConnectClient
      .Configuration(port = server.getPort, retryPolicies = List(policy))
      .toSparkConnectClient
    try f(service, client)
    finally {
      client.shutdown()
      server.shutdownNow()
    }
  }

  private val command = proto.Plan(proto.Plan.OpType.Command(proto.Command()))
  private val query = proto.Plan(proto.Plan.OpType.Root(proto.Relation()))

  // Catalog changes are sent as queries, so both kinds need the same protection.
  Seq("command" -> command, "query" -> query).foreach { case (kind, plan) =>
    test(s"a $kind that is the first call does not run again on a restarted server") {
      withClient(new RestartingServer) { (service, client) =>
        val error = intercept[Exception](client.execute(plan).toList)
        assert(error.getMessage.contains("SESSION_CHANGED"), error.getMessage)
        assertEquals(service.runs.get, 1)
        assertEquals(service.observed.asScala.toList, List(Some("before"), Some("before")))
      }
    }
  }

  test("an execution after another call needs no extra request") {
    withClient(new RestartingServer) { (service, client) =>
      client.sparkVersion
      intercept[Exception](client.execute(command).toList)
      assertEquals(service.runs.get, 1)
      assertEquals(service.analyzeCalls.get, 1)
    }
  }

  test("a server that sends no session id is asked only once") {
    withClient(new RestartingServer(restarts = false, sendsSessionId = false)) {
      (service, client) =>
        (1 to 3).foreach(_ => client.execute(command).toList)
        assertEquals(service.runs.get, 3)
        assertEquals(service.analyzeCalls.get, 1)
        assertEquals(service.observed.asScala.toSet, Set(Option.empty[String]))
    }
  }

  test("concurrent first executions all carry the session id") {
    withClient(new RestartingServer(restarts = false)) { (service, client) =>
      implicit val ec: ExecutionContext = ExecutionContext.global
      val runs = Future.sequence(
        (1 to 8).map(_ => Future(blocking(client.execute(command).toList)))
      )
      Await.result(runs, FiniteDuration(30, "s"))
      assertEquals(service.observed.asScala.toList, List.fill(8)(Option("before")))
      assertEquals(service.analyzeCalls.get, 1)
    }
  }
}
