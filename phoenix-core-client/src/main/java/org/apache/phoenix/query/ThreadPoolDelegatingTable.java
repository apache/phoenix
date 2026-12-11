/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.phoenix.query;

import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Service;
import com.google.protobuf.ServiceException;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.Append;
import org.apache.hadoop.hbase.client.CheckAndMutate;
import org.apache.hadoop.hbase.client.CheckAndMutateResult;
import org.apache.hadoop.hbase.client.Delete;
import org.apache.hadoop.hbase.client.Durability;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Increment;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.RegionLocator;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.client.Row;
import org.apache.hadoop.hbase.client.RowMutations;
import org.apache.hadoop.hbase.client.Scan;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.coprocessor.Batch;
import org.apache.hadoop.hbase.client.metrics.ScanMetrics;
import org.apache.hadoop.hbase.filter.Filter;
import org.apache.hadoop.hbase.ipc.CoprocessorRpcChannel;
import org.apache.phoenix.thirdparty.com.google.common.base.Preconditions;

/**
 * Delegating {@link Table} wrapper used on HBase 3.0+ when an external {@link ExecutorService} is
 * supplied.
 * <p>
 * In HBase 3.0, {@code Connection.getTable(TableName, ExecutorService)} delegates to
 * {@code TableOverAsyncTable}, which executes RPCs and {@code ResultScanner} operations on HBase's
 * internal Netty event loops without submitting tasks to the caller-supplied
 * {@link ExecutorService}. This wrapper dispatches table RPC and scanner operations onto the
 * provided {@link ExecutorService} so that external thread-pool utilization stats and histograms
 * continue to be recorded as in HBase 2.x.
 * </p>
 */
public class ThreadPoolDelegatingTable implements Table {

  private final Table delegate;
  private final ExecutorService pool;

  public ThreadPoolDelegatingTable(Table delegate, ExecutorService pool) {
    this.delegate = Preconditions.checkNotNull(delegate);
    this.pool = Preconditions.checkNotNull(pool);
  }

  private <T> T executeOnPool(Callable<T> task) throws IOException {
    Future<T> future = pool.submit(task);
    try {
      return future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException(e);
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof IOException) {
        throw (IOException) cause;
      }
      if (cause instanceof RuntimeException) {
        throw (RuntimeException) cause;
      }
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw new IOException(cause);
    }
  }

  @Override
  public TableName getName() {
    return delegate.getName();
  }

  @Override
  public Configuration getConfiguration() {
    return delegate.getConfiguration();
  }

  @Override
  public TableDescriptor getDescriptor() throws IOException {
    return delegate.getDescriptor();
  }

  @Override
  public boolean exists(Get get) throws IOException {
    return executeOnPool(() -> delegate.exists(get));
  }

  @Override
  public boolean[] exists(List<Get> gets) throws IOException {
    return executeOnPool(() -> delegate.exists(gets));
  }

  @Override
  public void batch(List<? extends Row> actions, Object[] results)
    throws IOException, InterruptedException {
    try {
      executeOnPool(() -> {
        delegate.batch(actions, results);
        return null;
      });
    } catch (IOException e) {
      if (e.getCause() instanceof InterruptedException) {
        throw (InterruptedException) e.getCause();
      }
      throw e;
    }
  }

  @Override
  public <R> void batchCallback(List<? extends Row> actions, Object[] results,
    Batch.Callback<R> callback) throws IOException, InterruptedException {
    try {
      executeOnPool(() -> {
        delegate.batchCallback(actions, results, callback);
        return null;
      });
    } catch (IOException e) {
      if (e.getCause() instanceof InterruptedException) {
        throw (InterruptedException) e.getCause();
      }
      throw e;
    }
  }

  @Override
  public Result get(Get get) throws IOException {
    return executeOnPool(() -> delegate.get(get));
  }

  @Override
  public Result[] get(List<Get> gets) throws IOException {
    return executeOnPool(() -> delegate.get(gets));
  }

  @Override
  public ResultScanner getScanner(Scan scan) throws IOException {
    ResultScanner scanner = executeOnPool(() -> delegate.getScanner(scan));
    return new ThreadPoolDelegatingResultScanner(scanner);
  }

  @Override
  public ResultScanner getScanner(byte[] family) throws IOException {
    ResultScanner scanner = executeOnPool(() -> delegate.getScanner(family));
    return new ThreadPoolDelegatingResultScanner(scanner);
  }

  @Override
  public ResultScanner getScanner(byte[] family, byte[] qualifier) throws IOException {
    ResultScanner scanner = executeOnPool(() -> delegate.getScanner(family, qualifier));
    return new ThreadPoolDelegatingResultScanner(scanner);
  }

  @Override
  public void put(Put put) throws IOException {
    executeOnPool(() -> {
      delegate.put(put);
      return null;
    });
  }

  @Override
  public void put(List<Put> puts) throws IOException {
    executeOnPool(() -> {
      delegate.put(puts);
      return null;
    });
  }

  @Override
  public void delete(Delete delete) throws IOException {
    executeOnPool(() -> {
      delegate.delete(delete);
      return null;
    });
  }

  @Override
  public void delete(List<Delete> deletes) throws IOException {
    executeOnPool(() -> {
      delegate.delete(deletes);
      return null;
    });
  }

  @Override
  public CheckAndMutateResult checkAndMutate(CheckAndMutate checkAndMutate) throws IOException {
    return executeOnPool(() -> delegate.checkAndMutate(checkAndMutate));
  }

  @Override
  public List<CheckAndMutateResult> checkAndMutate(List<CheckAndMutate> checkAndMutates)
    throws IOException {
    return executeOnPool(() -> delegate.checkAndMutate(checkAndMutates));
  }

  @Override
  public Result mutateRow(RowMutations rm) throws IOException {
    return executeOnPool(() -> delegate.mutateRow(rm));
  }

  @Override
  public Result append(Append append) throws IOException {
    return executeOnPool(() -> delegate.append(append));
  }

  @Override
  public Result increment(Increment increment) throws IOException {
    return executeOnPool(() -> delegate.increment(increment));
  }

  @Override
  public long incrementColumnValue(byte[] row, byte[] family, byte[] qualifier, long amount)
    throws IOException {
    return executeOnPool(() -> delegate.incrementColumnValue(row, family, qualifier, amount));
  }

  @Override
  public long incrementColumnValue(byte[] row, byte[] family, byte[] qualifier, long amount,
    Durability durability) throws IOException {
    return executeOnPool(
      () -> delegate.incrementColumnValue(row, family, qualifier, amount, durability));
  }

  @Override
  public void close() throws IOException {
    delegate.close();
  }

  @Override
  public CoprocessorRpcChannel coprocessorService(byte[] row) {
    return delegate.coprocessorService(row);
  }

  @Override
  public <T extends Service, R> Map<byte[], R> coprocessorService(Class<T> service, byte[] startKey,
    byte[] endKey, Batch.Call<T, R> callable) throws ServiceException, Throwable {
    try {
      return pool.submit(() -> {
        try {
          return delegate.coprocessorService(service, startKey, endKey, callable);
        } catch (Throwable t) {
          throw new ExecutionException(t);
        }
      }).get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw e;
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof ExecutionException && cause.getCause() != null) {
        throw cause.getCause();
      }
      throw cause;
    }
  }

  @Override
  public <T extends Service, R> void coprocessorService(Class<T> service, byte[] startKey,
    byte[] endKey, Batch.Call<T, R> callable, Batch.Callback<R> callback)
    throws ServiceException, Throwable {
    Future<?> future = pool.submit(() -> {
      try {
        delegate.coprocessorService(service, startKey, endKey, callable, callback);
        return null;
      } catch (Throwable t) {
        throw new ExecutionException(t);
      }
    });
    try {
      future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw e;
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof ExecutionException && cause.getCause() != null) {
        throw cause.getCause();
      }
      throw cause;
    }
  }

  @Override
  public <R extends Message> Map<byte[], R> batchCoprocessorService(
    MethodDescriptor methodDescriptor, Message request, byte[] startKey, byte[] endKey,
    R responsePrototype) throws ServiceException, Throwable {
    try {
      return pool.submit(() -> {
        try {
          return delegate.batchCoprocessorService(methodDescriptor, request, startKey, endKey,
            responsePrototype);
        } catch (Throwable t) {
          throw new ExecutionException(t);
        }
      }).get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw e;
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof ExecutionException && cause.getCause() != null) {
        throw cause.getCause();
      }
      throw cause;
    }
  }

  @Override
  public <R extends Message> void batchCoprocessorService(MethodDescriptor methodDescriptor,
    Message request, byte[] startKey, byte[] endKey, R responsePrototype,
    Batch.Callback<R> callback) throws ServiceException, Throwable {
    Future<?> future = pool.submit(() -> {
      try {
        delegate.batchCoprocessorService(methodDescriptor, request, startKey, endKey,
          responsePrototype, callback);
        return null;
      } catch (Throwable t) {
        throw new ExecutionException(t);
      }
    });
    try {
      future.get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw e;
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof ExecutionException && cause.getCause() != null) {
        throw cause.getCause();
      }
      throw cause;
    }
  }

  @Override
  public long getRpcTimeout(TimeUnit unit) {
    return delegate.getRpcTimeout(unit);
  }

  @Override
  public long getReadRpcTimeout(TimeUnit unit) {
    return delegate.getReadRpcTimeout(unit);
  }

  @Override
  public long getWriteRpcTimeout(TimeUnit unit) {
    return delegate.getWriteRpcTimeout(unit);
  }

  @Override
  public long getOperationTimeout(TimeUnit unit) {
    return delegate.getOperationTimeout(unit);
  }

  @Override
  public RegionLocator getRegionLocator() throws IOException {
    return delegate.getRegionLocator();
  }

  @Override
  public CheckAndMutateBuilder checkAndMutate(byte[] row, byte[] family) {
    return delegate.checkAndMutate(row, family);
  }

  @Override
  public CheckAndMutateWithFilterBuilder checkAndMutate(byte[] row, Filter filter) {
    return delegate.checkAndMutate(row, filter);
  }

  private class ThreadPoolDelegatingResultScanner implements ResultScanner {

    private final ResultScanner scannerDelegate;

    ThreadPoolDelegatingResultScanner(ResultScanner scannerDelegate) {
      this.scannerDelegate = scannerDelegate;
    }

    @Override
    public Result next() throws IOException {
      return executeOnPool(scannerDelegate::next);
    }

    @Override
    public Result[] next(int nbRows) throws IOException {
      return executeOnPool(() -> scannerDelegate.next(nbRows));
    }

    @Override
    public void close() {
      scannerDelegate.close();
    }

    @Override
    public boolean renewLease() {
      return scannerDelegate.renewLease();
    }

    @Override
    public ScanMetrics getScanMetrics() {
      return scannerDelegate.getScanMetrics();
    }

    @Override
    public Iterator<Result> iterator() {
      return new Iterator<Result>() {
        private Result nextResult = null;

        @Override
        public boolean hasNext() {
          if (nextResult != null) {
            return true;
          }
          try {
            nextResult = ThreadPoolDelegatingResultScanner.this.next();
            return nextResult != null;
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        }

        @Override
        public Result next() {
          if (!hasNext()) {
            throw new java.util.NoSuchElementException();
          }
          Result res = nextResult;
          nextResult = null;
          return res;
        }
      };
    }
  }
}

