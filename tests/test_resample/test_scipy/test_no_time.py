from geo_skeletons.classes import WindGrid, Wind
from geo_skeletons import GriddedSkeleton, PointSkeleton
import numpy as np
import pytest
from copy import deepcopy

from geo_skeletons.errors import SkeletonError
def test_cant_get_lonlat_from_cartesian_without_projection():
    grid = GriddedSkeleton(x=10, y=20)
    grid2 = GriddedSkeleton(lon=5, lat=6)

    with pytest.raises(SkeletonError):
        grid.resample.grid(grid2)

def test_scipy_grid_grid():
    data = WindGrid(
        lon=(10, 20), lat=(50, 60)
    )
    data.set_spacing(nx=11, ny=21)
    data.set_u(10)
    data.set_v(5)

    new_grid = GriddedSkeleton(lon=(10.1, 20.1), lat=(50.1, 60.1))
    new_grid.set_spacing(nx=11, ny=21)

    new_data = data.resample.grid(new_grid, engine='scipy')

    assert new_data.is_gridded()
    np.testing.assert_array_almost_equal(new_data.lon(), new_grid.lon())
    np.testing.assert_array_almost_equal(new_data.lat(), new_grid.lat())

    np.testing.assert_array_almost_equal(new_data.u(), data.u())
    np.testing.assert_array_almost_equal(new_data.v(), data.v())

    new_data = data.resample.grid(new_grid, engine='scipy', fill_value=np.nan)
    np.testing.assert_array_almost_equal(new_data.lon(), new_grid.lon())
    np.testing.assert_array_almost_equal(new_data.lat(), new_grid.lat())

    np.testing.assert_array_almost_equal(new_data.u()[:-1,:-1], data.u()[:-1,:-1])
    np.testing.assert_array_almost_equal(new_data.v()[:-1,:-1], data.v()[:-1,:-1])

    assert np.all(np.isnan(new_data.u()[-1,:]))
    assert np.all(np.isnan(new_data.u()[:,-1]))
def test_scipy_point_grid():
    data = Wind(
        lon=(10, 20), lat=(50, 60)
    )
    data.set_u(10)
    data.set_v(5)

    new_grid = GriddedSkeleton(lon=(10.1, 20.1), lat=(50.1, 60.1))
    new_grid.set_spacing(nx=11, ny=21)

    new_data = data.resample.grid(new_grid, engine='scipy')

    assert new_data.is_gridded()
    np.testing.assert_array_almost_equal(new_data.lon(), new_grid.lon())
    np.testing.assert_array_almost_equal(new_data.lat(), new_grid.lat())

    np.testing.assert_array_almost_equal(np.mean(new_data.u()), np.mean(data.u()))
    np.testing.assert_array_almost_equal(np.mean(new_data.v()), np.mean(data.v()))

def test_scipy_grid_point():
    data = WindGrid(
        lon=(10, 20), lat=(50, 60)
    )
    data.set_spacing(nx=11, ny=21)
    data.set_u(10)
    data.set_v(5)

    new_grid = PointSkeleton(lon=(10.1, 19.9), lat=(50.1, 59.9))

    new_data = data.resample.grid(new_grid, engine='scipy')

    assert not new_data.is_gridded()
    np.testing.assert_array_almost_equal(new_data.lon(), new_grid.lon())
    np.testing.assert_array_almost_equal(new_data.lat(), new_grid.lat())

    np.testing.assert_array_almost_equal(np.mean(new_data.u()), np.mean(data.u()))
    np.testing.assert_array_almost_equal(np.mean(new_data.v()), np.mean(data.v()))

def test_scipy_point_point():
    data = Wind(
        lon=(10, 20), lat=(50, 60)
    )
    data.set_u(10)
    data.set_v(5)

    new_grid = PointSkeleton(lon=(10.1, 20.1), lat=(50.1, 60.1))
    

    new_data = data.resample.grid(new_grid, engine='scipy')

    assert not new_data.is_gridded()
    np.testing.assert_array_almost_equal(new_data.lon(), new_grid.lon())
    np.testing.assert_array_almost_equal(new_data.lat(), new_grid.lat())

    np.testing.assert_array_almost_equal(new_data.u(), data.u())
    np.testing.assert_array_almost_equal(new_data.v(), data.v())

def test_nan_treatment_point_point_to_utm():
    data = Wind(lon=(10,11,12,20), lat=(50,50,51,60))
    data_high = Wind(lon=(10,11,12,20), lat=(50,50,51,60))
    data_nan = Wind(lon=(10,11,12,20), lat=(50,50,51,60))
    
    data.set_dd(0)
    data.set_ff(10)
    
    u = deepcopy(data.u())
    v= deepcopy(data.v())
    u[0] = 100
    v[0] = 100
    data_high.set_u(u)
    data_high.set_v(v)

    unan = deepcopy(data.u())
    vnan= deepcopy(data.v())

    unan[0] = np.nan
    vnan[0] = np.nan
    
    data_nan.set_u(unan)
    data_nan.set_v(vnan)


    grid = Wind(x=data.edges('x'),y=data.edges('y'), crs=data.proj.utm())

    new_data_high = data_high.resample.grid(grid, engine='scipy')
    new_data_high_from_nan = data_nan.resample.grid(grid, mask_nan=100, engine='scipy')
    new_data_drop_nan = data_nan.resample.grid(grid, drop_nan=True, engine='scipy')

    np.testing.assert_array_almost_equal(new_data_high.u(), new_data_high_from_nan.u())
    np.testing.assert_array_almost_equal(new_data_high.v(), new_data_high_from_nan.v())
    np.testing.assert_array_almost_equal(data.u()[[1,-1]], new_data_drop_nan.u(wrt='lonlat'))
    np.testing.assert_array_almost_equal(data.v()[[1,-1]], new_data_drop_nan.v(wrt='lonlat'))

def test_nan_treatment_point_point():
    data = Wind(lon=(10,11,12,20), lat=(50,50,51,60))
    data_high = Wind(lon=(10,11,12,20), lat=(50,50,51,60))
    data_nan = Wind(lon=(10,11,12,20), lat=(50,50,51,60))
    
    data.set_dd(0)
    data.set_ff(10)
    
    u = deepcopy(data.u())
    v= deepcopy(data.v())
    u[0] = 100
    v[0] = 100
    data_high.set_u(u)
    data_high.set_v(v)

    unan = deepcopy(data.u())
    vnan= deepcopy(data.v())

    unan[0] = np.nan
    vnan[0] = np.nan
    
    data_nan.set_u(unan)
    data_nan.set_v(vnan)


    grid = Wind(lon=(10.1,11.1,12.1,20.1), lat=(50.1,50.1,51.1,60.1))

    new_data = data.resample.grid(grid, engine='scipy')
    new_data_high = data_high.resample.grid(grid, engine='scipy')
    new_data_high_from_nan = data_nan.resample.grid(grid, mask_nan=100, engine='scipy')
    new_data_drop_nan = data_nan.resample.grid(grid, drop_nan=True, engine='scipy')

    np.testing.assert_array_almost_equal(new_data_high.u(), new_data_high_from_nan.u())
    np.testing.assert_array_almost_equal(new_data_high.v(), new_data_high_from_nan.v())

    u[0] = u[1]
    v[0] = v[1]
    np.testing.assert_array_almost_equal(u, new_data_drop_nan.u())
    np.testing.assert_array_almost_equal(v, new_data_drop_nan.v())

def test_nan_treatment_grid_grid():
    data = WindGrid(lon=(10,20), lat=(50,60))
    data_high = WindGrid(lon=(10,20), lat=(50,60))
    data_nan = WindGrid(lon=(10,20), lat=(50,60))
    data.set_spacing(nx=10, ny=11)
    data_high.set_spacing(nx=10, ny=11)
    data_nan.set_spacing(nx=10, ny=11)

    data.set_dd(0)
    data.set_ff(10)
    
    u = deepcopy(data.u())
    v= deepcopy(data.v())
    u[0] = 100
    v[0] = 100
    data_high.set_u(u)
    data_high.set_v(v)

    unan = deepcopy(data.u())
    vnan= deepcopy(data.v())

    unan[0] = np.nan
    vnan[0] = np.nan
    
    data_nan.set_u(unan)
    data_nan.set_v(vnan)


    grid = WindGrid(lon=(10.5,19.5),lat=(50.5,59.51))
    grid.set_spacing(nx=10, ny=11)
    
    new_data = data.resample.grid(grid, engine='scipy')
    new_data_high = data_high.resample.grid(grid, engine='scipy')
    new_data_high_from_nan = data_nan.resample.grid(grid, mask_nan=100, engine='scipy')
    new_data_drop_nan = data_nan.resample.grid(grid, drop_nan=True, engine='scipy')
    
    np.testing.assert_array_almost_equal(new_data_high.u(), new_data_high_from_nan.u())
    np.testing.assert_array_almost_equal(new_data_high.v(), new_data_high_from_nan.v())
    # The dropped latitude is equal to the second latitude in original data
    np.testing.assert_array_almost_equal(new_data.u()[1:,:], new_data_drop_nan.u()[1:,:])
    np.testing.assert_array_almost_equal(new_data.v()[1:,:], new_data_drop_nan.v()[1:,:])
    np.testing.assert_array_almost_equal(new_data.u()[1,:], new_data_drop_nan.u()[0,:])
    np.testing.assert_array_almost_equal(new_data.v()[1,:], new_data_drop_nan.v()[0,:])

def test_nan_treatment_grid_point():
    data = WindGrid(lon=(10,20), lat=(50,60))
    data_high = WindGrid(lon=(10,20), lat=(50,60))
    data_nan = WindGrid(lon=(10,20), lat=(50,60))
    data.set_spacing(nx=10, ny=11)
    data_high.set_spacing(nx=10, ny=11)
    data_nan.set_spacing(nx=10, ny=11)

    data.set_dd(0)
    data.set_ff(10)
    
    u = deepcopy(data.u())
    v= deepcopy(data.v())
    u[0] = 100
    v[0] = 100
    data_high.set_u(u)
    data_high.set_v(v)

    unan = deepcopy(data.u())
    vnan= deepcopy(data.v())

    unan[0] = np.nan
    vnan[0] = np.nan
    
    data_nan.set_u(unan)
    data_nan.set_v(vnan)


    grid = Wind(lon=(10.1,11.1,12.1,20.1), lat=(50.1,50.1,51.1,60.1))

    new_data = data.sel(lat=slice(51,60)).resample.grid(grid, engine='scipy')
    new_data_high = data_high.resample.grid(grid, engine='scipy')
    new_data_high_from_nan = data_nan.resample.grid(grid, mask_nan=100, engine='scipy')
    new_data_drop_nan = data_nan.resample.grid(grid, drop_nan=True, engine='scipy')

    np.testing.assert_array_almost_equal(new_data_high.u(), new_data_high_from_nan.u())
    np.testing.assert_array_almost_equal(new_data_high.v(), new_data_high_from_nan.v())
    np.testing.assert_array_almost_equal(new_data.u(), new_data_drop_nan.u())
    np.testing.assert_array_almost_equal(new_data.v(), new_data_drop_nan.v())


def test_nan_treatment_point_grid():
    data = Wind(lon=(10,11,12,20), lat=(50,50,51,60))
    data_high = Wind(lon=(10,11,12,20), lat=(50,50,51,60))
    data_nan = Wind(lon=(10,11,12,20), lat=(50,50,51,60))

    data.set_dd(0)
    data.set_ff(10)
    
    u = deepcopy(data.u())
    v= deepcopy(data.v())
    u[0] = 100
    v[0] = 100
    data_high.set_u(u)
    data_high.set_v(v)

    unan = deepcopy(data.u())
    vnan= deepcopy(data.v())

    unan[0] = np.nan
    vnan[0] = np.nan
    
    data_nan.set_u(unan)
    data_nan.set_v(vnan)

    grid = WindGrid(lon=(10.5,19.5),lat=(50.5,59.5))
    grid.set_spacing(nx=10, ny=11)

    new_data = data.sel(inds=slice(1,None)).resample.grid(grid, engine='scipy')
    new_data_high = data_high.resample.grid(grid, engine='scipy')
    new_data_high_from_nan = data_nan.resample.grid(grid, mask_nan=100, engine='scipy')
    new_data_drop_nan = data_nan.resample.grid(grid, drop_nan=True, engine='scipy')

    np.testing.assert_array_almost_equal(new_data_high.u(), new_data_high_from_nan.u())
    np.testing.assert_array_almost_equal(new_data_high.v(), new_data_high_from_nan.v())
    np.testing.assert_array_almost_equal(new_data.u(), new_data_drop_nan.u())
    np.testing.assert_array_almost_equal(new_data.v(), new_data_drop_nan.v())

def test_scipy_dont_regrid_empty_vars():
    data = WindGrid(
        lon=(10, 20), lat=(50, 60)
    )
    data.set_spacing(nx=11, ny=21)
    data.set_u(10)
    data.set_v(5)

    new_grid = GriddedSkeleton(lon=(10.1, 20.1), lat=(50.1, 60.1))
    new_grid.set_spacing(nx=11, ny=21)

    new_data = data.resample.grid(new_grid, engine='scipy')

    assert new_data.u(strict=True) is not None
    assert new_data.v(strict=True) is not None
    
    data = WindGrid(
        lon=(10, 20), lat=(50, 60)
    )
    data.set_spacing(nx=11, ny=21)
    data.set_u(10)
    
    new_grid = GriddedSkeleton(lon=(10.1, 20.1), lat=(50.1, 60.1))
    new_grid.set_spacing(nx=11, ny=21)

    new_data = data.resample.grid(new_grid, engine='scipy')

    assert new_data.u(strict=True) is not None
    assert new_data.v(strict=True) is None