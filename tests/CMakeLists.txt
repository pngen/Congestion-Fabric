
# Congestion Fabric tests. No test timeouts anywhere.
add_executable(cf_smoke smoke.cpp)
target_link_libraries(cf_smoke PRIVATE CongestionFabric::CongestionFabric)
add_test(NAME cf_smoke COMMAND cf_smoke)

add_executable(cf_accounting accounting.cpp)
target_link_libraries(cf_accounting PRIVATE CongestionFabric::CongestionFabric)
add_test(NAME cf_accounting COMMAND cf_accounting)

add_executable(cf_persistence persistence.cpp)
target_link_libraries(cf_persistence PRIVATE CongestionFabric::CongestionFabric)
add_test(NAME cf_persistence COMMAND cf_persistence)

add_executable(cf_physical physical_traffic.cpp)
target_link_libraries(cf_physical PRIVATE CongestionFabric::CongestionFabric ws2_32)
add_test(NAME cf_physical COMMAND cf_physical)

add_executable(cf_regression regression.cpp)
target_link_libraries(cf_regression PRIVATE CongestionFabric::CongestionFabric)
add_test(NAME cf_regression COMMAND cf_regression)

add_executable(cf_contract contract.cpp)
target_link_libraries(cf_contract PRIVATE CongestionFabric::CongestionFabric)
if(WIN32 AND CONGFABRIC_BUILD_TOOLS)
  # The same contract against the real programs.
  target_link_libraries(cf_contract PRIVATE ws2_32)
  target_compile_definitions(cf_contract PRIVATE CF_COORDINATOR_EXE="$<TARGET_FILE:cfcoordinator>"
                                                 CF_WORKER_EXE="$<TARGET_FILE:cfworker>")
endif()
add_test(NAME cf_contract COMMAND cf_contract)

if(WIN32 AND CONGFABRIC_BUILD_TOOLS)
  add_executable(cf_coordinator_session coordinator_session.cpp)
  target_link_libraries(cf_coordinator_session PRIVATE CongestionFabric::CongestionFabric ws2_32)
  target_compile_definitions(cf_coordinator_session PRIVATE CF_COORDINATOR_EXE="$<TARGET_FILE:cfcoordinator>")
  add_test(NAME cf_coordinator_session COMMAND cf_coordinator_session)
endif()

add_executable(cf_property property.cpp)
target_link_libraries(cf_property PRIVATE CongestionFabric::CongestionFabric)
add_test(NAME cf_property COMMAND cf_property)

add_executable(cf_concurrency concurrency.cpp)
target_link_libraries(cf_concurrency PRIVATE CongestionFabric::CongestionFabric)
add_test(NAME cf_concurrency COMMAND cf_concurrency)

add_executable(cf_adversarial adversarial.cpp)
target_link_libraries(cf_adversarial PRIVATE CongestionFabric::CongestionFabric)
add_test(NAME cf_adversarial COMMAND cf_adversarial)

# Real OS-process multiprocess proof + coordinator restart (framed TCP).
find_program(POWERSHELL_EXEC powershell)
if(POWERSHELL_EXEC AND CONGFABRIC_BUILD_TOOLS)
  add_test(NAME cf_multiprocess
    COMMAND ${POWERSHELL_EXEC} -NoProfile -ExecutionPolicy Bypass -File ${CMAKE_CURRENT_SOURCE_DIR}/multiprocess.ps1
            -ToolsDir $<TARGET_FILE_DIR:cfcoordinator> -WorkDir ${CMAKE_CURRENT_BINARY_DIR}/mp)
  add_test(NAME cf_coordinator_restart
    COMMAND ${POWERSHELL_EXEC} -NoProfile -ExecutionPolicy Bypass -File ${CMAKE_CURRENT_SOURCE_DIR}/coordinator_restart.ps1
            -ToolsDir $<TARGET_FILE_DIR:cfcoordinator> -WorkDir ${CMAKE_CURRENT_BINARY_DIR}/restart)
endif()

if(CONGFABRIC_BUILD_CUDA_PROOFS)
  add_test(NAME cf_cuda_proof COMMAND cu_proof)
  set_tests_properties(cf_cuda_proof PROPERTIES RESOURCE_LOCK gpu)
endif()
if(CONGFABRIC_BUILD_CUDA_PROOFS AND POWERSHELL_EXEC)
  add_test(NAME cf_cuda_death
    COMMAND ${POWERSHELL_EXEC} -NoProfile -ExecutionPolicy Bypass -File ${CMAKE_CURRENT_SOURCE_DIR}/cuda_death.ps1
            -CudaDir $<TARGET_FILE_DIR:cu_worker> -WorkDir ${CMAKE_CURRENT_BINARY_DIR}/cudadeath)
  set_tests_properties(cf_cuda_death PROPERTIES RESOURCE_LOCK gpu)
  if(CONGFABRIC_BUILD_TOOLS)
    add_test(NAME cf_cuda_integrated
      COMMAND ${POWERSHELL_EXEC} -NoProfile -ExecutionPolicy Bypass -File ${CMAKE_CURRENT_SOURCE_DIR}/cuda_integrated.ps1
              -ToolsDir $<TARGET_FILE_DIR:cfcoordinator> -CudaDir $<TARGET_FILE_DIR:cu_worker>
              -WorkDir ${CMAKE_CURRENT_BINARY_DIR}/cudaint)
    set_tests_properties(cf_cuda_integrated PROPERTIES RESOURCE_LOCK gpu)
  endif()
endif()
