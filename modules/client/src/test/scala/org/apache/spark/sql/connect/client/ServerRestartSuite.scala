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

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._

import io.grpc.{ServerBuilder, Status}
import io.grpc.stub.StreamObserver

import org.apache.spark.connect.proto

class ServerRestartSuite extends munit.FunSuite {

  /**
   * Runs the first plan it gets, then restarts before replying: it forgets the operation and gets a
   * new server-side session id. Like Spark, it refuses a request that carries the old id.
   */
  private class RestartingServer extends proto.SparkConnectServiceGrpc.SparkConnectService {
    val runs = new AtomicInteger()
    val analyzeCalls = new AtomicInteger()
    val observed = new CopyOnWriteArrayList[Option[String]]()
    @volatile private var serverSession = "before"

    override def executePlan(
        r: proto.ExecutePlanRequest,
        out: StreamObserver[proto.ExecutePlanResponse]
    ): Unit = {
      observed.add(r.clientObservedServerSideSessionId)
      if (r.clientObservedServerSideSessionId.exists(_ != serverSession)) {
        fail(out, "INVALID_HANDLE.SESSION_CHANGED")
      } else if (runs.incrementAndGet() == 1) {
        serverSession = "after"
        out.onError(Status.UNAVAILABLE.asRuntimeException())
      } else {
        out.onNext(
          proto.ExecutePlanResponse(
            sessionId = r.sessionId,
            serverSideSessionId = serverSession,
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
        proto.AnalyzePlanResponse(sessionId = r.sessionId, serverSideSessionId = serverSession)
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

  private def withClient(f: (RestartingServer, SparkConnectClient) => Unit): Unit = {
    val service = new RestartingServer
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

  test("a command that is the first call does not run again on a restarted server") {
    withClient { (service, client) =>
      val error = intercept[Exception](client.execute(command).toList)
      assert(error.getMessage.contains("SESSION_CHANGED"), error.getMessage)
      assertEquals(service.runs.get, 1)
      assertEquals(service.observed.asScala.toList, List(Some("before"), Some("before")))
    }
  }

  test("a command after another call does not run again and needs no extra request") {
    withClient { (service, client) =>
      client.sparkVersion
      intercept[Exception](client.execute(command).toList)
      assertEquals(service.runs.get, 1)
      assertEquals(service.analyzeCalls.get, 1)
    }
  }

  test("a query that is the first call still recovers and needs no extra request") {
    withClient { (service, client) =>
      assertEquals(client.execute(query).toList.size, 1)
      assertEquals(service.runs.get, 2)
      assertEquals(service.analyzeCalls.get, 0)
    }
  }
}
